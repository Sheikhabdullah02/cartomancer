"""Stages 1-3: raw ingestion, schema/timestamp normalisation and event quality assessment."""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType

from src.configuration.settings import VALID_EVENT_TYPES

# Explicit schema: avoids a second pass for inference and fixes the types.
# transactionid is nullable: only 'transaction' events carry one.
RAW_SCHEMA = StructType([
    StructField("timestamp", LongType(), True),
    StructField("visitorid", LongType(), True),
    StructField("event", StringType(), True),
    StructField("itemid", LongType(), True),
    StructField("transactionid", LongType(), True),
])


def read_raw_events(spark: SparkSession, path) -> DataFrame:
    """Stage 1 - read events.csv unchanged (the immutable source of truth)."""
    return spark.read.csv(str(path), header=True, schema=RAW_SCHEMA, mode="PERMISSIVE")


def normalise_events(raw: DataFrame) -> DataFrame:
    """Stage 2 - keep original Unix-ms value as `ts_ms`, add a Spark timestamp `event_time` (UTC)."""
    return (
        raw.withColumnRenamed("timestamp", "ts_ms")
        .withColumn("event", F.lower(F.trim(F.col("event"))))
        .withColumn("event_time", (F.col("ts_ms") / 1000).cast("timestamp"))
        .select("ts_ms", "event_time", "visitorid", "itemid", "event", "transactionid")
    )


def clean_events(events: DataFrame):
    """Stage 3 - documented cleaning. Returns (clean_events, cleaning_log DataFrame).

    Rules (each one is counted, nothing is dropped silently):
      R1 drop rows whose visitorid, itemid, event or ts_ms is null (cannot form an anchor / key)
      R2 drop rows whose event type is not one of view/addtocart/transaction
      R3 drop exact duplicate rows (all five columns identical): an identical repeated log line
         carries no extra behavioural information and would inflate every historical count.
    """
    spark = events.sparkSession
    n0 = events.count()
    r1 = events.filter(
        F.col("visitorid").isNotNull() & F.col("itemid").isNotNull()
        & F.col("event").isNotNull() & F.col("ts_ms").isNotNull()
    )
    n1 = r1.count()
    r2 = r1.filter(F.col("event").isin(*VALID_EVENT_TYPES))
    n2 = r2.count()
    r3 = r2.dropDuplicates()
    n3 = r3.count()
    log = spark.createDataFrame(
        [
            ("input rows", n0, 0),
            ("R1 null key fields removed", n0 - n1, n0 - n1),
            ("R2 invalid event type removed", n1 - n2, n1 - n2),
            ("R3 exact duplicates removed", n2 - n3, n2 - n3),
            ("rows after cleaning", n3, n0 - n3),
        ],
        "step string, rows long, removed_cumulative long",
    )
    return r3, log


def quality_summary(raw_norm: DataFrame, cleaned: DataFrame) -> DataFrame:
    """Compact long-format data-quality table (metric, value) for saving as an artefact."""
    spark = raw_norm.sparkSession
    s = raw_norm.agg(
        F.count("*").alias("total_events"),
        F.countDistinct("visitorid").alias("unique_visitors"),
        F.countDistinct("itemid").alias("unique_items"),
        F.min("ts_ms").alias("min_ts_ms"),
        F.max("ts_ms").alias("max_ts_ms"),
        F.min("event_time").cast("string").alias("min_event_time_utc"),
        F.max("event_time").cast("string").alias("max_event_time_utc"),
        *[F.sum(F.col(c).isNull().cast("long")).alias(f"null_{c}") for c in raw_norm.columns if c != "event_time"],
        F.sum((~F.col("event").isin(*VALID_EVENT_TYPES)).cast("long")).alias("invalid_event_types"),
        F.sum(((F.col("event") == "transaction") & F.col("transactionid").isNotNull()).cast("long")).alias("transactions_with_id"),
        F.sum(((F.col("event") == "transaction") & F.col("transactionid").isNull()).cast("long")).alias("transactions_without_id"),
        F.sum(((F.col("event") != "transaction") & F.col("transactionid").isNotNull()).cast("long")).alias("non_transactions_with_id"),
    ).collect()[0].asDict()
    total = s["total_events"]
    s["exact_duplicate_rows"] = total - raw_norm.dropDuplicates().count()
    for ev, n in {r["event"]: r["count"] for r in raw_norm.groupBy("event").count().collect()}.items():
        s[f"events_{ev}"] = n
    s["rows_after_cleaning"] = cleaned.count()
    s["distinct_transaction_ids"] = cleaned.filter(F.col("event") == "transaction").select("transactionid").distinct().count()
    rows = [(k, str(v)) for k, v in s.items()]
    return spark.createDataFrame(rows, "metric string, value string")
