"""Stage 4 - visitor-item prediction anchor extraction."""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.configuration.settings import ANCHOR_EVENT


def build_anchors(events: DataFrame) -> DataFrame:
    """One anchor per (visitorid, itemid): the earliest `addtocart` event.

    Grouping is on BOTH keys (never visitor-only or item-only). Ties on the earliest timestamp
    collapse to the single (visitorid, itemid, ts_ms) triple because we aggregate with min().
    Extra metadata: how many add-to-cart events the pair eventually has (post-hoc statistic, kept
    only for auditing - NOT a feature, as it uses future information).
    """
    return (
        events.filter(F.col("event") == ANCHOR_EVENT)
        .groupBy("visitorid", "itemid")
        .agg(F.min("ts_ms").alias("prediction_ts_ms"))
        .withColumn("prediction_time", (F.col("prediction_ts_ms") / 1000).cast("timestamp"))
        .withColumn("anchor_id", F.sha2(F.concat_ws("|", "visitorid", "itemid", "prediction_ts_ms"), 256))
        .select("anchor_id", "visitorid", "itemid", "prediction_ts_ms", "prediction_time")
    )


def validate_anchors(events: DataFrame, anchors: DataFrame) -> dict:
    """Spark-side validation: uniqueness, completeness and 'earliest' property."""
    pairs = events.filter(F.col("event") == ANCHOR_EVENT).select("visitorid", "itemid").distinct().count()
    n = anchors.count()
    dup = anchors.groupBy("visitorid", "itemid").count().filter("count > 1").count()
    nulls = anchors.filter(
        F.col("visitorid").isNull() | F.col("itemid").isNull() | F.col("prediction_ts_ms").isNull()
    ).count()
    # no add-to-cart for the same pair may precede its anchor
    earlier = (
        events.filter(F.col("event") == ANCHOR_EVENT)
        .join(anchors, ["visitorid", "itemid"])
        .filter(F.col("ts_ms") < F.col("prediction_ts_ms"))
        .count()
    )
    return {
        "anchor_rows": n,
        "distinct_addtocart_pairs": pairs,
        "pairs_with_more_than_one_anchor": dup,
        "null_key_rows": nulls,
        "addtocarts_earlier_than_anchor": earlier,
        "pass": n == pairs and dup == 0 and nulls == 0 and earlier == 0,
    }
