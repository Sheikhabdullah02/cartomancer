"""Stage 9 - leakage and integrity auditing (Spark-native)."""
from __future__ import annotations

from typing import Dict, List

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.configuration.settings import HORIZON_MS, OUTCOME_EVENT, WINDOWS_MS
from src.features.registry import ENTITY_KEYS, FEATURE_NAMES, REGISTRY


def _check(name: str, passed: bool, detail: str) -> dict:
    return {"check": name, "passed": bool(passed), "detail": detail}


def integrity_checks(table: DataFrame, anchors_expected: int, partitions: Dict[str, DataFrame],
                     b1: int, b2: int) -> List[dict]:
    """Structural checks on the final feature table and its partitions."""
    out = []
    n = table.count()
    out.append(_check("one row per anchor", n == anchors_expected, f"table rows={n}, expected anchors={anchors_expected}"))
    out.append(_check("anchor_id unique", table.select("anchor_id").distinct().count() == n, f"distinct anchor_id vs {n}"))
    n_pairs = table.select("visitorid", "itemid").distinct().count()
    out.append(_check("visitor-item pair unique (first add-to-cart only)", n_pairs == n, f"distinct pairs={n_pairs}"))
    n_vit = table.select("visitorid", "itemid", "prediction_ts_ms").distinct().count()
    out.append(_check("visitor-item-anchor unique", n_vit == n, f"distinct triples={n_vit}"))
    nulls = table.filter(F.col("anchor_id").isNull() | F.col("visitorid").isNull() | F.col("itemid").isNull()
                         | F.col("prediction_ts_ms").isNull() | F.col("prediction_time").isNull()).count()
    out.append(_check("no null identifiers/timestamps", nulls == 0, f"rows with null id/ts={nulls}"))
    bad = table.filter(F.col("target").isNull() | ~F.col("target").isin(0, 1)).count()
    out.append(_check("target is binary and non-null", bad == 0, f"invalid target rows={bad}"))
    neg_exprs = [F.sum((F.col(s.name) < 0).cast("long")).alias(s.name) for s in REGISTRY
                 if s.dtype in ("long", "double") and s.aggregation != "calendar"]
    neg = table.agg(*neg_exprs).collect()[0].asDict()
    neg = {k: v for k, v in neg.items() if v}
    out.append(_check("no negative counts/durations", not neg, f"offenders={neg or 'none'}"))
    zero_gap = table.filter(
        (F.col("v_secs_since_last_activity") <= 0) | (F.col("i_secs_since_last_activity") <= 0)
        | (F.col("vi_secs_since_last_interaction") <= 0)).count()
    out.append(_check("recency > 0 (same-timestamp events excluded)", zero_gap == 0, f"rows with recency<=0: {zero_gap}"))
    rows_sum = sum(p.count() for p in partitions.values())
    in_parts = table.filter(F.col("split").isin(*partitions)).count()
    out.append(_check("partitions are disjoint subsets of the table", rows_sum == in_parts <= n,
                      f"partition rows={rows_sum}, table rows={n}, purged={n - rows_sum}"))
    ids = None
    for p in partitions.values():
        ids = p.select("anchor_id") if ids is None else ids.union(p.select("anchor_id"))
    out.append(_check("no anchor appears in two partitions", ids.distinct().count() == rows_sum, "union distinct vs sum"))
    schemas = {k: [(f.name, f.dataType.simpleString()) for f in p.schema.fields] for k, p in partitions.items()}
    ref = next(iter(schemas.values()))
    out.append(_check("identical schema across partitions", all(s == ref for s in schemas.values()), f"{len(ref)} columns"))
    rng = {k: p.agg(F.min("prediction_ts_ms").alias("lo"), F.max("prediction_ts_ms").alias("hi")).collect()[0]
           for k, p in partitions.items()}
    chrono = (rng["train"]["hi"] + HORIZON_MS <= b1 <= rng["validation"]["lo"]
              and rng["validation"]["hi"] + HORIZON_MS <= b2 <= rng["test"]["lo"])
    out.append(_check("chronological order incl. 24h purge", chrono,
                      f"train max={rng['train']['hi']}, val={rng['validation']['lo']}..{rng['validation']['hi']}, "
                      f"test min={rng['test']['lo']}, b1={b1}, b2={b2}"))
    dist = {k: p.agg(F.avg("target")).collect()[0][0] for k, p in partitions.items()}
    ok = all(v is not None and 0.0 < v < 0.5 for v in dist.values())
    out.append(_check("class balance plausible (0 < positive rate < 50% in every partition)", ok,
                      ", ".join(f"{k}={v:.4f}" for k, v in dist.items())))
    return out


def target_recheck(table: DataFrame, events: DataFrame, horizon_ms: int = HORIZON_MS) -> dict:
    """Independent recomputation of the label (timestamp-typed join with interval arithmetic) and
    comparison with the stored target."""
    p = events.filter(F.col("event") == OUTCOME_EVENT).select("visitorid", "itemid", "event_time")
    t = table.select("anchor_id", "visitorid", "itemid", "prediction_time", "target")
    pos = (
        t.join(p, ["visitorid", "itemid"])
        .filter((F.col("event_time") > F.col("prediction_time"))
                & (F.col("event_time") <= F.col("prediction_time") + F.expr(f"INTERVAL {horizon_ms // 1000} SECONDS")))
        .select("anchor_id").distinct()
    )
    chk = (t.join(pos.withColumn("recomputed", F.lit(1)), "anchor_id", "left")
           .withColumn("recomputed", F.coalesce("recomputed", F.lit(0))))
    mism = chk.filter(F.col("recomputed") != F.col("target")).count()
    return _check("target re-derived independently (timestamp interval join)", mism == 0, f"mismatching rows={mism}")


def brute_force_reconciliation(table: DataFrame, events: DataFrame, modulus: int = 10) -> dict:
    """Recompute every non-derived historical feature with explicit anchor x event joins (no window
    functions) for a deterministic ~1/modulus sample of anchors and compare with the table.

    A different technique plus an explicit `event_ts < anchor_ts` predicate independently proves both
    the arithmetic and the absence of future events."""
    sample = (table.filter(F.abs(F.hash("anchor_id")) % modulus == 0)
              .select("anchor_id", "visitorid", "itemid", "prediction_ts_ms"))
    ev = events.select(F.col("ts_ms").alias("e_ts"), F.col("visitorid").alias("e_v"),
                       F.col("itemid").alias("e_i"), "event")
    mism, n = {}, 0
    for entity, keys in ENTITY_KEYS.items():
        specs = [s for s in REGISTRY if s.entity == entity and s.aggregation not in ("ratio", "calendar")]
        cond = [sample[k] == ev["e_v" if k == "visitorid" else "e_i"] for k in keys]
        j = sample.join(ev, cond, "left")
        T = F.col("prediction_ts_ms")
        before = F.col("e_ts") < T
        aggs = []
        for s in specs:
            ms = WINDOWS_MS.get(s.window)
            inwin = before if ms is None else before & (F.col("e_ts") >= T - ms)
            typ = F.col("event").isin(*s.source_events)
            if s.aggregation == "count":
                aggs.append(F.sum((inwin & typ).cast("long")).alias(s.name))
            elif s.aggregation == "count_distinct":
                x = {"item": F.col("e_i"), "visitor": F.col("e_v"), "day": F.floor(F.col("e_ts") / 86_400_000)}[s.distinct_of]
                aggs.append(F.countDistinct(F.when(inwin, x)).alias(s.name))
            elif s.aggregation == "seconds_since_last":
                aggs.append(((F.max("prediction_ts_ms") - F.max(F.when(inwin & typ, F.col("e_ts")))) / 1000.0).alias(s.name))
            elif s.aggregation == "seconds_since_first":
                aggs.append(((F.max("prediction_ts_ms") - F.min(F.when(inwin & typ, F.col("e_ts")))) / 1000.0).alias(s.name))
        brute = j.groupBy("anchor_id").agg(*aggs)
        a = brute.alias("b").join(table.alias("t"), "anchor_id")
        bad = []
        for s in specs:
            b, t = F.col(f"b.{s.name}"), F.col(f"t.{s.name}")
            if s.dtype == "long":
                neq = ~(F.coalesce(b, F.lit(0)) == F.coalesce(t, F.lit(0)))
            else:
                neq = ~((b.isNull() & t.isNull()) | (b.isNotNull() & t.isNotNull() & (F.abs(b - t) < 1e-6)))
            bad.append(F.sum(neq.cast("long")).alias(s.name))
        res = a.agg(F.count("*").alias("_n"), *bad).collect()[0].asDict()
        n = res.pop("_n")
        mism.update({k: v for k, v in res.items() if v})
    nfeat = sum(1 for s in REGISTRY if s.aggregation not in ("ratio", "calendar"))
    return _check("brute-force join reconciliation of base historical features", not mism and n > 0,
                  f"{nfeat} base features x {n} sampled anchors; mismatching features={mism or 'none'}")


def future_invariance_check(compute_fn, events: DataFrame, anchors: DataFrame, table: DataFrame) -> dict:
    """Poison test: delete every event after a cutoff, recompute the features of all anchors at or
    before the cutoff and demand identical values. A feature that peeked at the future would change.
    `compute_fn(events, anchors)` is the production feature function."""
    cutoff = anchors.approxQuantile("prediction_ts_ms", [0.5], 0.0)[0]
    ev_cut = events.filter(F.col("ts_ms") <= cutoff)
    an_cut = anchors.filter(F.col("prediction_ts_ms") <= cutoff)
    redo = compute_fn(ev_cut, an_cut)
    orig = table.filter(F.col("prediction_ts_ms") <= cutoff).select("anchor_id", *FEATURE_NAMES)
    joined = redo.alias("r").join(orig.alias("o"), "anchor_id")
    diffs = [F.sum((~F.col(f"r.{n}").eqNullSafe(F.col(f"o.{n}"))).cast("long")).alias(n) for n in FEATURE_NAMES]
    d = joined.agg(F.count("*").alias("_n"), *diffs).collect()[0].asDict()
    n_rows = d.pop("_n")
    bad = {k: v for k, v in d.items() if v}
    return _check("future-invariance (features unchanged when all events after a cutoff are deleted)",
                  not bad and n_rows == an_cut.count(),
                  f"{n_rows} anchors at/before cutoff recomputed; differing features={bad or 'none'}")
