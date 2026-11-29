"""
==============================================================================
spark/apps/ml/loader.py
Unified, hardened kline Parquet loader for the ML layer.

Handles both the legacy sample schema (scripts/fetch_sample_data.py) and the
teammate's unified historical/streaming Parquet schema:
  - Validates only the columns actually required by features.py and labels.py
    (does NOT require ingested_at, data_source, interval, or is_closed).
  - Fails loudly with a clear ValueError if any required column is missing.
  - When an `interval` column is present, keeps only `interval == '1m'` and
    logs how many non-1m rows were dropped.
  - When an `is_closed` column is present, keeps only `is_closed == True`
    (dropping provisional streaming updates).
  - Deduplicates on `(symbol, open_time)`, preferring the row with the latest
    `event_time` (and `processed_at` as tie-breaker / fallback) when present.
==============================================================================
"""

import logging
from typing import Tuple

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

logger = logging.getLogger("crypto_ml_loader")

REQUIRED_KLINE_COLUMNS: Tuple[str, ...] = (
    "symbol",
    "open_time",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "number_of_trades",
    "taker_buy_base_volume",
)


def clean_klines(df: DataFrame, source_desc: str = "<DataFrame>") -> DataFrame:
    """
    Validate, filter, and deduplicate a raw klines DataFrame for ML consumption.

    Rules:
      1. Require only REQUIRED_KLINE_COLUMNS (fail loudly if any are missing).
      2. If `interval` exists, keep only `interval == '1m'` and log dropped rows.
      3. If `is_closed` exists, keep only `is_closed == True`.
      4. Deduplicate on `(symbol, open_time)`, keeping the row with the latest
         `event_time` / `processed_at` when present.

    Args:
        df: Raw PySpark DataFrame of klines.
        source_desc: Human-readable path or description for log/error messages.

    Returns:
        Cleaned PySpark DataFrame ready for feature engineering and labeling.

    Raises:
        ValueError: If any required kline column is missing.
    """
    missing_cols = sorted(set(REQUIRED_KLINE_COLUMNS) - set(df.columns))
    if missing_cols:
        raise ValueError(
            f"Input klines dataset ({source_desc}) is missing required columns: {missing_cols}. "
            f"Required columns: {list(REQUIRED_KLINE_COLUMNS)}; found: {sorted(df.columns)}"
        )

    cleaned = df

    if "interval" in cleaned.columns:
        before_interval = cleaned.count()
        cleaned = cleaned.filter(F.col("interval") == F.lit("1m"))
        after_interval = cleaned.count()
        dropped_interval = before_interval - after_interval
        logger.info(
            "Filtered interval == '1m' on %s: kept %d rows, dropped %d non-1m rows.",
            source_desc,
            after_interval,
            dropped_interval,
        )

    if "is_closed" in cleaned.columns:
        before_closed = cleaned.count()
        cleaned = cleaned.filter(F.col("is_closed") == F.lit(True))
        after_closed = cleaned.count()
        dropped_closed = before_closed - after_closed
        logger.info(
            "Filtered is_closed == true on %s: kept %d rows, dropped %d provisional/null rows.",
            source_desc,
            after_closed,
            dropped_closed,
        )

    order_cols = []
    if "event_time" in cleaned.columns:
        order_cols.append(F.col("event_time").desc_nulls_last())
    if "processed_at" in cleaned.columns:
        order_cols.append(F.col("processed_at").desc_nulls_last())

    before_dedup = cleaned.count()
    if order_cols:
        dedup_window = Window.partitionBy("symbol", "open_time").orderBy(*order_cols)
        cleaned = (
            cleaned.withColumn("_loader_row_num", F.row_number().over(dedup_window))
            .filter(F.col("_loader_row_num") == 1)
            .drop("_loader_row_num")
        )
    else:
        cleaned = cleaned.dropDuplicates(["symbol", "open_time"])
    after_dedup = cleaned.count()
    dropped_dedup = before_dedup - after_dedup
    if dropped_dedup > 0:
        logger.info(
            "Deduplicated (symbol, open_time) on %s: kept %d rows, dropped %d duplicate rows.",
            source_desc,
            after_dedup,
            dropped_dedup,
        )

    return cleaned


def load_klines(spark: SparkSession, path: str) -> DataFrame:
    """
    Read a klines Parquet dataset and apply unified ML schema hardening rules.

    Args:
        spark: Active SparkSession.
        path: Local or HDFS path to the klines Parquet dataset.

    Returns:
        Cleaned PySpark DataFrame containing unique closed 1m klines.

    Raises:
        ValueError: If any required kline column is missing.
    """
    logger.info("Reading klines Parquet from: %s", path)
    raw_df = spark.read.parquet(path)
    return clean_klines(raw_df, source_desc=path)
