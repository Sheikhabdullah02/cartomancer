"""Unit tests on tiny synthetic Spark DataFrames (never a substitute for the real dataset)."""
import csv
import random

import pytest
from pyspark.sql import functions as F

from src.configuration.settings import HORIZON_MS
from src.features.engine import compute_features
from src.ingestion.loader import clean_events
from src.labelling.target import build_target, restrict_to_complete_horizon
from src.partitioning.splitter import assign_split, split_boundaries
from src.temporal.anchors import build_anchors, validate_anchors

H = 3_600_000
D = 24 * H
T = 1_500_000_000_000  # 2017-07-14 02:40:00 UTC (a Friday), arbitrary anchor instant


def feat(make_events, rows):
    ev = make_events(rows)
    an = build_anchors(ev)
    return ev, an, compute_features(ev, an)


def one(df, **filters):
    cond = None
    for k, v in filters.items():
        c = F.col(k) == v
        cond = c if cond is None else cond & c
    return df.filter(cond).collect()[0]


# ---------------------------------------------------------------- ingestion
def test_cleaning_removes_exact_duplicates_and_invalid_rows_with_counts(make_events):
    ev = make_events([(T, 1, 1, "view"), (T, 1, 1, "view"), (T, 1, 1, "bogus"), (T + 1, 1, 1, "view")])
    clean, log = clean_events(ev)
    steps = {r.step: r.rows for r in log.collect()}
    assert steps["R2 invalid event type removed"] == 1
    assert steps["R3 exact duplicates removed"] == 1
    assert clean.count() == 2


# ---------------------------------------------------------------- anchors
def test_first_addtocart_selected_per_visitor_item_pair(make_events):
    ev = make_events([
        (T + 50, 1, 10, "addtocart"), (T + 10, 1, 10, "addtocart"),      # earliest = T+10
        (T + 5, 1, 11, "addtocart"),                                       # same visitor, other item
        (T + 99, 2, 10, "addtocart"),                                      # same item, other visitor
        (T + 1, 3, 10, "view"),                                            # a view is never an anchor
        (T + 20, 4, 12, "addtocart"), (T + 20, 4, 12, "addtocart"),         # tie on the earliest timestamp
    ])
    a = build_anchors(ev)
    got = {(r.visitorid, r.itemid): r.prediction_ts_ms for r in a.collect()}
    assert got == {(1, 10): T + 10, (1, 11): T + 5, (2, 10): T + 99, (4, 12): T + 20}
    res = validate_anchors(ev, a)
    assert res["pass"] and res["anchor_rows"] == 4


def test_visitor_item_uniqueness(make_events):
    rows = [(T + k, v, i, "addtocart") for k, (v, i) in enumerate([(1, 1), (1, 1), (1, 2), (2, 1), (2, 1), (2, 1)])]
    a = build_anchors(make_events(rows))
    assert a.count() == 3
    assert a.groupBy("visitorid", "itemid").count().filter("count>1").count() == 0
    assert a.select("anchor_id").distinct().count() == 3


# ---------------------------------------------------------------- features
@pytest.fixture(scope="module")
def scenario(spark, make_events):
    rows = [
        # visitor 1, ANCHOR = first cart of item 100 at T
        (T - 2 * H, 1, 100, "view"),
        (T - 30 * 60_000, 1, 200, "view"),
        (T - 10_000, 1, 100, "view"),
        (T - 3 * D, 1, 300, "addtocart"),
        (T - 10 * D, 1, 400, "transaction"),
        (T, 1, 100, "addtocart"),                # <-- anchor
        (T, 1, 500, "view"),                     # same timestamp, same visitor: must be ignored
        (T + 60_000, 1, 100, "view"),            # future
        (T + 2 * H, 1, 100, "transaction"),      # future purchase (this is the TARGET, never a feature)
        # other visitors on item 100
        (T - 5 * 60_000, 2, 100, "view"),
        (T - 3 * H, 3, 100, "view"),
        (T - 2 * D, 3, 100, "addtocart"),
        (T - 1 * D, 3, 100, "transaction"),      # exactly 24h before: inside the 24h window
        (T, 4, 100, "view"),                     # same timestamp, other visitor: ignored
        (T + 1, 5, 100, "view"),                 # future
    ]
    ev, an, f = feat(make_events, rows)
    return ev, an, f.cache()


def test_visitor_level_aggregation(scenario):
    _, _, f = scenario
    r = one(f, visitorid=1, itemid=100)
    assert (r["v_views_1h"], r["v_views_24h"], r["v_views_7d"], r["v_views_all"]) == (2, 3, 3, 3)
    assert (r["v_carts_24h"], r["v_carts_7d"], r["v_carts_all"]) == (0, 1, 1)
    assert (r["v_purchases_7d"], r["v_purchases_all"]) == (0, 1)       # the purchase is 10 days old
    assert (r["v_activity_1h"], r["v_activity_24h"], r["v_activity_7d"], r["v_activity_all"]) == (2, 3, 4, 5)
    assert r["v_distinct_items_all"] == 4                               # 100,200,300,400 (500 is same-timestamp)
    assert r["v_active_days_all"] == len({(T - d) // 86_400_000 for d in (2 * H, 30 * 60_000, 10_000, 3 * D, 10 * D)})
    assert r["v_secs_since_last_activity"] == 10.0
    assert r["v_secs_since_first_activity"] == 10 * 86400.0
    assert r["v_view_share_all"] == pytest.approx(0.6)
    assert r["v_cart_share_all"] == pytest.approx(0.2)
    assert r["v_purchase_share_all"] == pytest.approx(0.2)


def test_item_level_aggregation(scenario):
    _, _, f = scenario
    r = one(f, visitorid=1, itemid=100)
    assert (r["i_views_1h"], r["i_views_24h"], r["i_views_7d"], r["i_views_all"]) == (2, 4, 4, 4)
    assert (r["i_carts_24h"], r["i_carts_7d"], r["i_carts_all"]) == (0, 1, 1)
    assert (r["i_purchases_7d"], r["i_purchases_all"]) == (1, 1)
    assert (r["i_activity_24h"], r["i_activity_all"]) == (5, 6)         # purchase at exactly T-24h is inside
    assert r["i_distinct_visitors_all"] == 3
    assert r["i_secs_since_last_activity"] == 10.0
    assert r["i_cart_to_view_rate_all"] == pytest.approx(0.25)
    assert r["i_purchase_to_cart_rate_all"] == pytest.approx(1.0)


def test_visitor_item_aggregation(scenario):
    _, _, f = scenario
    r = one(f, visitorid=1, itemid=100)
    assert (r["vi_views_1h"], r["vi_views_24h"], r["vi_views_7d"], r["vi_views_all"]) == (1, 2, 2, 2)
    assert r["vi_purchases_all"] == 0                                   # the later purchase is the target, not history
    assert r["vi_prior_interactions_all"] == 2
    assert r["vi_secs_since_last_interaction"] == 10.0
    assert r["vi_secs_since_first_interaction"] == 7200.0
    assert r["anchor_hour_utc"] == (T // 3_600_000) % 24 and r["anchor_dayofweek"] == 6


def test_no_history_gives_zero_counts_and_null_recency(make_events):
    _, _, f = feat(make_events, [(T, 1, 1, "addtocart")])
    r = f.collect()[0]
    assert r["v_activity_all"] == 0 and r["i_views_all"] == 0 and r["vi_views_all"] == 0
    assert r["v_secs_since_last_activity"] is None and r["v_view_share_all"] is None
    assert r["i_cart_to_view_rate_all"] is None


def test_window_edges_inclusive_start_exclusive_anchor(make_events):
    rows = [(T, 1, 1, "addtocart"),
            (T - H, 1, 7, "view"),            # exactly 1h before: INSIDE the 1h window
            (T - H - 1, 1, 8, "view"),        # 1 ms outside the 1h window (still in 24h)
            (T - 1, 1, 9, "view"),            # 1 ms before the anchor: inside
            (T - 7 * D, 1, 6, "view"),        # exactly 7d: inside the 7d window
            (T - 7 * D - 1, 1, 5, "view")]    # 1 ms outside 7d
    _, _, f = feat(make_events, rows)
    r = f.collect()[0]
    assert (r["v_views_1h"], r["v_views_24h"], r["v_views_7d"], r["v_views_all"]) == (2, 3, 4, 5)


def test_future_events_and_same_timestamp_events_are_excluded(make_events):
    rows = [(T, 1, 1, "addtocart"), (T, 1, 1, "view"), (T, 1, 2, "view"), (T, 2, 1, "view"), (T, 2, 1, "transaction"),
            (T + 1, 1, 1, "view"), (T + D, 1, 1, "transaction")]
    _, _, f = feat(make_events, rows)
    r = one(f, visitorid=1, itemid=1)
    for c in ("v_activity_all", "i_activity_all", "vi_prior_interactions_all", "i_distinct_visitors_all", "v_distinct_items_all"):
        assert r[c] == 0, c
    assert r["vi_secs_since_last_interaction"] is None


def test_features_identical_when_future_deleted(scenario):
    ev, an, f = scenario
    redo = compute_features(ev.filter(F.col("ts_ms") <= T), an.filter(F.col("prediction_ts_ms") <= T))
    cols = f.columns
    a = f.filter(F.col("prediction_ts_ms") <= T).select(cols).orderBy("anchor_id").collect()
    b = redo.select(cols).orderBy("anchor_id").collect()
    assert a == b and len(a) > 0


def test_feature_row_count_equals_anchor_count(scenario):
    _, an, f = scenario
    assert f.count() == an.count() == f.select("anchor_id").distinct().count()


# ---------------------------------------------------------------- target
def test_target_interval_boundaries_and_matching(make_events):
    cases = {  # visitor -> (purchases as (ts, visitor, item), expected number of qualifying purchases)
        1: ([(T - 1, 1, 50)], 0),                      # purchase before the anchor
        2: ([(T, 2, 50)], 0),                          # at the anchor timestamp: excluded (strict >)
        3: ([(T + 1, 3, 50)], 1),                      # shortly after
        4: ([(T + D, 4, 50)], 1),                      # exactly 24h: included (<=)
        5: ([(T + D + 1, 5, 50)], 0),                  # just beyond 24h
        6: ([(T + H, 99, 50)], 0),                     # different visitor
        7: ([(T + H, 7, 51)], 0),                      # different item
        8: ([(T + H, 8, 50), (T + 2 * H, 8, 50), (T + 3 * H, 8, 50)], 3),   # several qualifying purchases
        9: ([], 0),
    }
    rows = []
    for v, (purch, _) in cases.items():
        rows.append((T, v, 50, "addtocart"))
        rows += [(t, vv, i, "transaction") for t, vv, i in purch]
    ev = make_events(rows)
    an = build_anchors(ev)
    tg = build_target(an, ev)
    assert tg.count() == an.count() == 9                          # no row multiplication
    got = {r.anchor_id: (r.target, r.n_qualifying_purchases) for r in tg.collect()}
    amap = {r.visitorid: r.anchor_id for r in an.collect()}
    for v, (_, n) in cases.items():
        assert got[amap[v]] == (1 if n else 0, n), f"visitor {v}"


def test_censored_anchors_are_excluded(make_events):
    ev = make_events([(T, 1, 1, "addtocart"), (T + 10, 2, 2, "addtocart"), (T + D + 5, 4, 4, "addtocart")])
    keep, n_ex, last = restrict_to_complete_horizon(build_anchors(ev), ev)
    assert last == T + D + 5 and n_ex == 2 and keep.count() == 1


# ---------------------------------------------------------------- split
def test_chronological_split_with_purge(spark):
    rows = [(f"a{k}", T + k * H) for k in range(0, 1000)]       # one anchor per hour, ~41 days
    df = spark.createDataFrame(rows, "anchor_id string, prediction_ts_ms long")
    b1, b2 = split_boundaries(df, 0.7, 0.15)
    s = assign_split(df, b1, b2)
    rng = {r["split"]: (r["lo"], r["hi"], r["n"]) for r in
           s.groupBy("split").agg(F.min("prediction_ts_ms").alias("lo"), F.max("prediction_ts_ms").alias("hi"),
                                  F.count("*").alias("n")).collect()}
    assert set(rng) == {"train", "validation", "test", "purged"}
    assert rng["train"][1] + HORIZON_MS <= b1 <= rng["validation"][0]
    assert rng["validation"][1] + HORIZON_MS <= b2 <= rng["test"][0]
    assert sum(v[2] for v in rng.values()) == 1000
    assert rng["purged"][2] == 46                                # two guard bands of 23 hourly anchors (ts in (b-24h, b))
    assert abs(rng["train"][2] - (700 - 23)) <= 2 and rng["test"][2] > 100


# ---------------------------------------------------------------- end-to-end integrity on a synthetic log
def test_full_pipeline_on_synthetic_csv(spark, tmp_path):
    from src.pipeline_runner import run
    rnd = random.Random(7)
    rows = []
    for k in range(600):
        v, i = rnd.randint(1, 120), rnd.randint(1, 40)
        t = T + rnd.randint(0, 30 * D)
        for _ in range(rnd.randint(0, 3)):
            rows.append((t - rnd.randint(1, 5 * D), v, i, "view"))
        rows.append((t, v, i, "addtocart"))
        if rnd.random() < 0.25:
            rows.append((t + rnd.randint(1, 36 * H), v, i, "transaction"))
    rows += [(T + 31 * D, 999, 999, "view")]                      # extends the log so late anchors are complete
    rows += rows[:20]                                              # exact duplicates
    rnd.shuffle(rows)
    p = tmp_path / "events.csv"
    with open(p, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["timestamp", "visitorid", "event", "itemid", "transactionid"])
        for n, (t, v, i, e) in enumerate(rows):
            w.writerow([t, v, e, i, n + 1 if e == "transaction" else ""])
    res = run(p, tmp_path / "out", tmp_path / "rep", heavy_audit=True, spark=spark)
    failed = [c for c in res["checks"] if not c["passed"]]
    assert not failed, failed
    assert res["counts"]["final feature table rows"] > 100
    assert (tmp_path / "rep" / "feature_dictionary.md").exists()
    assert (tmp_path / "out" / "partitions" / "train").exists()
