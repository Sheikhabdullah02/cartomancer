"""Central orchestrator: runs the ten stages end-to-end and writes every artefact.

Usage:  python -m src.pipeline_runner [--events data/events.csv] [--skip-heavy-audit]
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import platform
import sys
import time
from pathlib import Path

from pyspark.sql import functions as F

from src.configuration.settings import HORIZON_MS, PATHS, get_spark
from src.features.engine import compute_features
from src.features.registry import FEATURE_NAMES
from src.ingestion.loader import clean_events, normalise_events, quality_summary, read_raw_events
from src.labelling.target import build_target, restrict_to_complete_horizon
from src.partitioning.splitter import assign_split, split_boundaries
from src.quality import audit
from src.quality.reporting import write_data_quality_report, write_feature_dictionary, write_validation_report
from src.temporal.anchors import build_anchors, validate_anchors

TABLE_COLUMNS = ["anchor_id", "visitorid", "itemid", "prediction_ts_ms", "prediction_time"] + FEATURE_NAMES + ["target", "split"]


def _utc(ms: int) -> str:
    return dt.datetime.fromtimestamp(ms / 1000, dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def content_hash(df) -> int:
    """Order-independent fingerprint of a DataFrame (sum of row hashes) for reproducibility checks."""
    return df.select(F.sum(F.hash(*[F.col(c) for c in df.columns]).cast("long"))).collect()[0][0]


def run(events_path: Path = PATHS.raw_events, outputs: Path = PATHS.outputs, reports: Path = PATHS.reports,
        heavy_audit: bool = True, spark=None) -> dict:
    t_start = time.time()
    stage_seconds = {}
    own_spark = spark is None
    spark = spark or get_spark()
    outputs.mkdir(parents=True, exist_ok=True)
    reports.mkdir(parents=True, exist_ok=True)

    def stage(name):
        class _T:
            def __enter__(s):
                s.t = time.time()
                print(f"[stage] {name} ...", flush=True)
            def __exit__(s, *a):
                stage_seconds[name] = time.time() - s.t
                print(f"[stage] {name} done in {stage_seconds[name]:.1f}s", flush=True)
        return _T()

    # 1-2 ingestion + normalisation
    with stage("1-2 ingestion and timestamp normalisation"):
        raw = read_raw_events(spark, events_path)
        norm = normalise_events(raw).cache()
        n_raw = norm.count()
    # 3 quality
    with stage("3 event quality assessment"):
        events, cleaning_log = clean_events(norm)
        events = events.cache()
        quality = quality_summary(norm, events)
        quality_rows = [(r["metric"], r["value"]) for r in quality.collect()]
        cleaning_rows = [(r["step"], r["rows"], r["removed_cumulative"]) for r in cleaning_log.collect()]
        with open(outputs / "data_quality_summary.csv", "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(["metric", "value"])
            w.writerows(quality_rows)
        n_events = events.count()
    # 4 anchors
    with stage("4 prediction anchor extraction"):
        anchors_all = build_anchors(events).cache()
        anchor_validation = validate_anchors(events, anchors_all)
        anchors, n_censored, last_ts = restrict_to_complete_horizon(anchors_all, events)
        anchors = anchors.cache()
        n_anchors_all = anchors_all.count()
        n_anchors = anchors.count()
    # 5-6 snapshot + registry
    with stage("5-6 historical snapshots and feature registry evaluation"):
        feats = compute_features(events, anchors).cache()
        n_feat_rows = feats.count()
    # 7 labelling
    with stage("7 purchase outcome labelling"):
        tgt = build_target(anchors, events)
        table = feats.join(tgt.select("anchor_id", "target"), "anchor_id", "left")
    # 8 partitioning
    with stage("8 temporal partitioning"):
        b1, b2 = split_boundaries(table)
        table = assign_split(table, b1, b2).select(*TABLE_COLUMNS).cache()
        n_table = table.count()
        parts = {k: table.filter(F.col("split") == k) for k in ("train", "validation", "test")}
    # 9 audit
    with stage("9 leakage and integrity audit"):
        checks = [
            _c("anchors: one per visitor-item pair, none null, none preceded by an earlier add-to-cart",
               anchor_validation["pass"], str({k: v for k, v in anchor_validation.items() if k != "pass"})),
            _c("feature rows == anchor rows (no row multiplication through joins)", n_feat_rows == n_anchors,
               f"feature rows={n_feat_rows}, anchors={n_anchors}"),
        ]
        checks += audit.integrity_checks(table, n_anchors, parts, b1, b2)
        checks.append(audit.target_recheck(table, events))
        checks.append(audit.brute_force_reconciliation(table, events))
        if heavy_audit:
            checks.append(audit.future_invariance_check(compute_features, events, anchors, table))
    # 10 export + reproducibility
    with stage("10 export and reproducibility"):
        ft_path, pt_path = outputs / "feature_table", outputs / "partitions"
        table.coalesce(1).write.mode("overwrite").parquet(str(ft_path))
        for k, p in parts.items():
            p.coalesce(1).write.mode("overwrite").parquet(str(pt_path / k))
        reread = spark.read.parquet(str(ft_path))
        h_mem, h_disk = content_hash(table), content_hash(reread)
        checks.append(_c("parquet round trip identical (content hash)", h_mem == h_disk and reread.count() == n_table,
                         f"hash in-memory={h_mem}, hash re-read={h_disk}, rows={reread.count()}"))
        part_rows = sum(spark.read.parquet(str(pt_path / k)).count() for k in parts)
        checks.append(_c("partition parquet files hold all partition rows", part_rows == sum(p.count() for p in parts.values()),
                         f"rows on disk={part_rows}"))
        if heavy_audit:
            again = compute_features(events, anchors).join(tgt.select("anchor_id", "target"), "anchor_id", "left")
            again = assign_split(again, b1, b2).select(*TABLE_COLUMNS)
            h2 = content_hash(again)
            checks.append(_c("deterministic: second end-to-end recomputation gives identical table", h2 == h_mem,
                             f"hash run1={h_mem}, hash run2={h2}"))
        dist = []
        for k in ("train", "validation", "test"):
            r = parts[k].agg(F.count("*").alias("n"), F.sum("target").alias("pos"),
                             F.min("prediction_ts_ms").alias("lo"), F.max("prediction_ts_ms").alias("hi")).collect()[0]
            dist.append({"split": k, "rows": r["n"], "positives": int(r["pos"]), "rate": r["pos"] / r["n"],
                         "from": _utc(r["lo"]), "to": _utc(r["hi"])})
        n_purged = n_table - sum(d["rows"] for d in dist)
        tot_pos = table.agg(F.sum("target")).collect()[0][0]

    findings = _findings(dict(quality_rows), cleaning_rows, n_raw, n_events)
    total = time.time() - t_start
    summary = {
        "run_timestamp_utc": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
        "spark_version": spark.version, "python_version": platform.python_version(),
        "total_seconds": total, "stage_seconds": stage_seconds,
        "counts": {"raw events": n_raw, "events after cleaning": n_events,
                   "anchors (all first add-to-carts)": n_anchors_all,
                   "anchors excluded: 24h outcome window beyond end of log": n_censored,
                   "final feature table rows": n_table,
                   "train": dist[0]["rows"], "validation": dist[1]["rows"], "test": dist[2]["rows"],
                   "purged (24h guard bands, flagged in table)": n_purged,
                   "positive targets (full table)": int(tot_pos)},
        "class_distribution": dist,
        "boundaries": {"b1_utc": _utc(b1), "b2_utc": _utc(b2), "log_end_utc": _utc(last_ts), "b1_ms": b1, "b2_ms": b2},
        "checks": checks, "all_passed": all(c["passed"] for c in checks),
        "n_features": len(FEATURE_NAMES),
        "limitations": [
            "Single-machine local Spark run; no cluster scaling was measured.",
            "Retailrocket has no sequence numbers: events sharing a millisecond cannot be ordered and are treated as unavailable.",
            "Anchors in the final 24h of the log are excluded because their outcome window is unobserved (right-censoring).",
            "Visitors/items can appear in several partitions (time-based, not entity-based split); history for later partitions legitimately includes earlier ones.",
            "Retailrocket visitor ids are cookie-like and may fragment one person across several ids; purchases by a different id of the same person are invisible to the target.",
            "Purged 24h guard bands before each split boundary are not part of any partition.",
        ],
    }
    write_data_quality_report(reports, quality_rows, cleaning_rows, {"findings": findings})
    write_feature_dictionary(reports)
    write_validation_report(reports, summary)
    print(f"\nPIPELINE {'SUCCEEDED' if summary['all_passed'] else 'COMPLETED WITH FAILED CHECKS'} in {total:.1f}s")
    if own_spark:
        spark.stop()
    return summary


def _c(name, passed, detail):
    return {"check": name, "passed": bool(passed), "detail": detail}


def _findings(q: dict, cleaning, n_raw, n_events):
    dup = int(q.get("exact_duplicate_rows", 0))
    return [
        f"{n_raw:,} raw events from {int(q['unique_visitors']):,} visitors on {int(q['unique_items']):,} items, "
        f"spanning {q['min_event_time_utc']} to {q['max_event_time_utc']} (UTC).",
        f"Event types: view={q.get('events_view')}, addtocart={q.get('events_addtocart')}, transaction={q.get('events_transaction')}; "
        f"invalid event types found: {q['invalid_event_types']}.",
        f"Missing values: visitorid={q['null_visitorid']}, itemid={q['null_itemid']}, event={q['null_event']}, "
        f"timestamp={q['null_ts_ms']}. transactionid is null on {q['null_transactionid']} rows by design: it is populated only for "
        f"'transaction' events ({q['transactions_with_id']} with id, {q['transactions_without_id']} without; "
        f"{q['non_transactions_with_id']} non-transaction rows carry an id).",
        f"Exact duplicate rows: {dup:,}. They were removed (rule R3): a repeated identical log line adds no behavioural information and "
        f"would inflate every historical count. Rows kept: {n_events:,}.",
        "Timestamps are Unix milliseconds; they were converted to Spark timestamps in UTC and the original value was kept as `ts_ms`.",
        (f"Rules R1 (missing key fields) and R2 (invalid event type) removed {cleaning[1][1]:,} and {cleaning[2][1]:,} rows respectively; "
         "they stay in the pipeline as guards."),
    ]


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--events", default=str(PATHS.raw_events))
    ap.add_argument("--skip-heavy-audit", action="store_true", help="skip the future-invariance and double-run checks")
    a = ap.parse_args()
    if not Path(a.events).exists():
        sys.exit(f"events file not found: {a.events}  (place events.csv in the data/ folder)")
    res = run(Path(a.events), heavy_audit=not a.skip_heavy_audit)
    sys.exit(0 if res["all_passed"] else 2)
