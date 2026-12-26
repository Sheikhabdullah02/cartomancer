"""Stage 7 - leakage-safe purchase outcome labelling.

Feature period : ts <  prediction_ts                      (past, strictly before the anchor)
Target period  : prediction_ts < ts <= prediction_ts + 24h (future, used ONLY here)
The two periods never overlap and neither includes the anchor instant itself.
A qualifying purchase must match BOTH visitorid and itemid.
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.configuration.settings import HORIZON_MS, OUTCOME_EVENT


def build_target(anchors: DataFrame, events: DataFrame, horizon_ms: int = HORIZON_MS) -> DataFrame:
    """Return [anchor_id, n_qualifying_purchases, target] with exactly one row per anchor.

    Several matching purchases are collapsed by aggregation (count per anchor_id) *before* the
    result is joined back, so the anchor row count can never be multiplied.
    """
    purchases = (
        events.filter(F.col("event") == OUTCOME_EVENT)
        .select("visitorid", "itemid", F.col("ts_ms").alias("purchase_ts_ms"))
    )
    matches = (
        anchors.select("anchor_id", "visitorid", "itemid", "prediction_ts_ms")
        .join(purchases, ["visitorid", "itemid"], "inner")
        .filter(
            (F.col("purchase_ts_ms") > F.col("prediction_ts_ms"))
            & (F.col("purchase_ts_ms") <= F.col("prediction_ts_ms") + F.lit(horizon_ms))
        )
        .groupBy("anchor_id")
        .agg(F.count("*").alias("n_qualifying_purchases"))
    )
    return (
        anchors.select("anchor_id")
        .join(matches, "anchor_id", "left")
        .withColumn("n_qualifying_purchases", F.coalesce("n_qualifying_purchases", F.lit(0)).cast("long"))
        .withColumn("target", (F.col("n_qualifying_purchases") > 0).cast("int"))
    )


def restrict_to_complete_horizon(anchors: DataFrame, events: DataFrame, horizon_ms: int = HORIZON_MS):
    """Anchors whose full 24h outcome window lies inside the observed log.

    Anchors in the last 24h of the log would get target=0 merely because the future was not
    recorded (right-censoring), so they are not valid supervised examples.
    Returns (kept_anchors, number_excluded, last_event_ts_ms).
    """
    last_ts = events.agg(F.max("ts_ms")).collect()[0][0]
    keep = anchors.filter(F.col("prediction_ts_ms") + F.lit(horizon_ms) <= F.lit(last_ts))
    return keep, anchors.count() - keep.count(), last_ts
