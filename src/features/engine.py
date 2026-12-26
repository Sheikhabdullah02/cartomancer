"""Stage 5-6 - historical snapshot construction and registry execution (all work done by Spark).

How the temporal snapshot is built
----------------------------------
Rather than join every anchor to every earlier event (a huge many-to-many join), we compute the
history of each (entity, timestamp) once with window functions over the full cleaned event log:

    Window.partitionBy(entity keys).orderBy(ts_ms).rangeBetween(-W, -1)

A *range* frame on the millisecond timestamp includes exactly the rows with
ts in [ts_row - W, ts_row - 1]. That gives (a) strictly-before semantics, (b) automatic exclusion
of the anchor event and of any other event with the same timestamp, and (c) time-based rather
than row-count-based windows. Rows are then joined back to the anchors on (entity keys, ts_ms).
All rows sharing an (entity, ts_ms) key receive identical values so deduplicating them is safe.
"""
from __future__ import annotations

from typing import Iterable, List, Optional

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from src.features.registry import ENTITY_KEYS, REGISTRY, FeatureSpec, WINDOW_MS

_MS_PER_DAY = 86_400_000


def prepare_event_log(events: DataFrame) -> DataFrame:
    """Add first-touch flags that allow *distinct counts* to be computed as running sums.

    A distinct count over a window cannot be done with count(distinct) in Spark window functions.
    Instead each (visitor,item) pair's very first event is flagged; the sum of those flags over a
    strictly-before range frame is exactly the number of distinct pairs first seen before T.
    (When several events of a pair share the first timestamp only one is flagged, but they are all
    inside or all outside any strictly-before frame together, so the sum stays exact.)
    """
    w_pair = Window.partitionBy("visitorid", "itemid").orderBy("ts_ms", "event")
    w_day = Window.partitionBy("visitorid", "event_day").orderBy("ts_ms", "event")
    return (
        events.withColumn("event_day", F.floor(F.col("ts_ms") / _MS_PER_DAY))
        .withColumn("first_pair_touch", (F.row_number().over(w_pair) == 1).cast("int"))
        .withColumn("first_day_touch", (F.row_number().over(w_day) == 1).cast("int"))
    )


def _frame(entity: str, window: str):
    keys = ENTITY_KEYS[entity]
    w = Window.partitionBy(*keys).orderBy("ts_ms")
    ms = WINDOW_MS[window]
    return w.rangeBetween(Window.unboundedPreceding if ms is None else -ms, -1)


def _event_match(spec: FeatureSpec) -> Column:
    return F.col("event").isin(*spec.source_events)


def _aggregate(spec: FeatureSpec) -> Column:
    """Translate one metadata record into a Spark window aggregate."""
    w = _frame(spec.entity, spec.window)
    if spec.aggregation == "count":
        return F.coalesce(F.sum(_event_match(spec).cast("long")).over(w), F.lit(0)).cast("long")
    if spec.aggregation == "count_distinct":
        flag = {"item": "first_pair_touch", "visitor": "first_pair_touch", "day": "first_day_touch"}[spec.distinct_of]
        return F.coalesce(F.sum(F.col(flag)).over(w), F.lit(0)).cast("long")
    if spec.aggregation == "seconds_since_last":
        return ((F.col("ts_ms") - F.max(F.when(_event_match(spec), F.col("ts_ms"))).over(w)) / 1000.0).cast("double")
    if spec.aggregation == "seconds_since_first":
        return ((F.col("ts_ms") - F.min(F.when(_event_match(spec), F.col("ts_ms"))).over(w)) / 1000.0).cast("double")
    raise ValueError(f"unsupported aggregation {spec.aggregation} for {spec.name}")


def _entity_snapshot(log: DataFrame, anchors: DataFrame, entity: str, specs: List[FeatureSpec]) -> DataFrame:
    keys = ENTITY_KEYS[entity] + ["ts_ms"]
    feats = log.select(*keys, *[_aggregate(s).alias(s.name) for s in specs]).dropDuplicates(keys)
    return feats


def compute_features(events: DataFrame, anchors: DataFrame, registry: Optional[Iterable[FeatureSpec]] = None) -> DataFrame:
    """Evaluate the registry for every anchor. Returns anchors + one column per feature.

    Output row count always equals anchors.count() (left joins on unique keys).
    """
    registry = list(registry or REGISTRY)
    log = prepare_event_log(events)
    base = anchors.withColumn("ts_ms", F.col("prediction_ts_ms"))
    for entity in ("visitor", "item", "visitor_item"):
        specs = [s for s in registry if s.entity == entity and s.aggregation != "ratio"]
        if not specs:
            continue
        snap = _entity_snapshot(log, anchors, entity, specs)
        base = base.join(snap, ENTITY_KEYS[entity] + ["ts_ms"], "left")
    # derived / context features are pure column expressions evaluated afterwards, in registry order
    for s in registry:
        if s.aggregation in ("ratio", "calendar"):
            base = base.withColumn(s.name, F.expr(s.expression))
    cast = {"long": "long", "double": "double", "int": "int"}
    id_cols = ["anchor_id", "visitorid", "itemid", "prediction_ts_ms", "prediction_time"]
    return base.select(*id_cols, *[F.col(s.name).cast(cast[s.dtype]).alias(s.name) for s in registry])
