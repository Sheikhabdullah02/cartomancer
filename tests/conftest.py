import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F  # noqa: E402

from src.configuration.settings import get_spark  # noqa: E402


@pytest.fixture(scope="session")
def spark():
    s = get_spark("rr_tests", shuffle_partitions=2, driver_memory="1g")
    yield s
    s.stop()


@pytest.fixture(scope="session")
def make_events(spark):
    """Build a normalised event DataFrame from (ts_ms, visitorid, itemid, event) tuples."""
    def _make(rows):
        df = spark.createDataFrame(
            [(int(t), int(v), int(i), e, (1000 + k) if e == "transaction" else None) for k, (t, v, i, e) in enumerate(rows)],
            "ts_ms long, visitorid long, itemid long, event string, transactionid long",
        )
        return df.withColumn("event_time", (F.col("ts_ms") / 1000).cast("timestamp")).select(
            "ts_ms", "event_time", "visitorid", "itemid", "event", "transactionid")
    return _make
