"""Stage 8 - chronological partitioning with a 24h purge at every boundary."""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.configuration.settings import HORIZON_MS, TRAIN_FRACTION, VALIDATION_FRACTION


def split_boundaries(df: DataFrame, train_fraction: float = TRAIN_FRACTION,
                     validation_fraction: float = VALIDATION_FRACTION):
    """Exact anchor-time quantiles (relativeError=0) -> (b_train_val, b_val_test) in ms."""
    q = df.approxQuantile("prediction_ts_ms", [train_fraction, train_fraction + validation_fraction], 0.0)
    return int(q[0]), int(q[1])


def assign_split(df: DataFrame, b1: int, b2: int, horizon_ms: int = HORIZON_MS) -> DataFrame:
    """Label each row train / validation / test / purged.

    train      : ts + 24h <= b1           (its whole target window ends before validation begins)
    validation : b1 <= ts, ts + 24h <= b2 (target window ends before test begins)
    test       : ts >= b2
    purged     : anchors in the 24h just before b1 or b2, whose target window would reach into the
                 next partition. They stay in the full table (flagged) but in no partition.
    Partitions are separated purely by anchor time, so a visitor/item may appear in several of
    them; this mirrors deployment (past visitors return).
    """
    ts = F.col("prediction_ts_ms")
    return df.withColumn(
        "split",
        F.when(ts + horizon_ms <= b1, "train")
        .when((ts >= b1) & (ts + horizon_ms <= b2), "validation")
        .when(ts >= b2, "test")
        .otherwise("purged"),
    )
