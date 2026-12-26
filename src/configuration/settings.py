"""Central configuration: paths, analytical constants and the Spark session factory."""
from __future__ import annotations

import os
import sys
from dataclasses import dataclass
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]

# ---- analytical constants (changing these changes the question) -------------
ANCHOR_EVENT = "addtocart"
OUTCOME_EVENT = "transaction"          # Retailrocket's name for a purchase
VALID_EVENT_TYPES = ("view", "addtocart", "transaction")
HORIZON_MS = 24 * 60 * 60 * 1000       # 24 hour outcome horizon, in milliseconds

# Historical windows used by the feature registry: label -> length in ms (None = all history)
WINDOWS_MS = {
    "1h": 60 * 60 * 1000,
    "24h": 24 * 60 * 60 * 1000,
    "7d": 7 * 24 * 60 * 60 * 1000,
    "all": None,
}

# ---- chronological split ------------------------------------------------------
TRAIN_FRACTION = 0.70
VALIDATION_FRACTION = 0.15            # remainder (0.15) is the test set


@dataclass(frozen=True)
class Paths:
    root: Path = PROJECT_ROOT
    raw_events: Path = PROJECT_ROOT / "data" / "events.csv"
    outputs: Path = PROJECT_ROOT / "outputs"
    reports: Path = PROJECT_ROOT / "reports"

    @property
    def feature_table(self) -> Path:
        return self.outputs / "feature_table"

    @property
    def partitions(self) -> Path:
        return self.outputs / "partitions"


PATHS = Paths()


def _prepare_environment() -> None:
    """Make PySpark use the interpreter running this code (important on Windows)."""
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)


def get_spark(app_name: str = "Retailrocket_EventTime_Analytics", shuffle_partitions: int = 8,
              driver_memory: str = "4g"):
    """Create a deterministic local Spark session.

    Settings :
      * local[*]                   - use all local cores
      * spark.sql.shuffle.partitions - 8, the data is ~2.7M rows so the default of 200 is wasteful
      * spark.sql.session.timeZone = UTC - timestamps are interpreted/printed in UTC everywhere
      * spark.driver.memory        - 4g (window operations over ~2.7M rows fit comfortably)
      * spark.sql.adaptive.enabled - off, for deterministic partition counts in tests/benchmarks
      * spark.ui.showConsoleProgress off - quiet logs
    """
    _prepare_environment()
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.master("local[*]")
        .appName(app_name)
        .config("spark.driver.memory", driver_memory)
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark
