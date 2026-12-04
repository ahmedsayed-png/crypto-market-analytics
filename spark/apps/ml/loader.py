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
from typing import Optional, Tuple

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

try:
    from spark.apps.spark_schemas import normalize_klines_parquet_df
except ImportError:
    try:
        from spark_schemas import normalize_klines_parquet_df
    except ImportError:
        normalize_klines_parquet_df = None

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


def _infer_partition_base_path(path: str) -> Optional[str]:
    """
    If `path` points to a Hive-style partition directory (e.g. .../klines/symbol=BTCUSDT/kline_date=2026-12-02),
    infer the root basePath (.../klines) so Spark preserves partition columns on read.
    """
    trimmed = path.rstrip("/")
    if not trimmed:
        return None
    parts = trimmed.split("/")
    removed = False
    while len(parts) > 1 and "=" in parts[-1]:
        parts.pop()
        removed = True
    if not removed:
        return None
    base = "/".join(parts)
    return base if base else None


def clean_klines(
    df: DataFrame,
    source_desc: str = "<DataFrame>",
    log_stats: bool = True,
    skip_dedup: bool = False,
) -> DataFrame:
    """
    Validate, filter, and optionally deduplicate a raw klines DataFrame for ML consumption.

    Rules:
      1. Require only REQUIRED_KLINE_COLUMNS (fail loudly if any are missing).
      2. If `interval` exists, keep only `interval == '1m'` and log dropped rows.
      3. If `is_closed` exists, keep only `is_closed == True`.
      4. Unless `skip_dedup=True`, deduplicate on `(symbol, open_time)`, keeping the
         row with the latest `event_time` / `processed_at` when present.

    Args:
        df: Raw PySpark DataFrame of klines.
        source_desc: Human-readable path or description for log/error messages.
        log_stats: If True (default), computes and logs row counts dropped at each
            stage using a single pre-dedup aggregation pass. Set False for lazy
            execution with zero eager Spark actions.
        skip_dedup: If True, skips `(symbol, open_time)` deduplication shuffle
            (use for already-cleaned historical lakes).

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

    has_interval = "interval" in df.columns
    has_is_closed = "is_closed" in df.columns

    before_dedup = 0
    if log_stats:
        interval_ok = (F.col("interval") == F.lit("1m")) if has_interval else F.lit(True)
        closed_ok = (F.col("is_closed") == F.lit(True)) if has_is_closed else F.lit(True)

        agg_exprs = [F.count(F.lit(1)).alias("total_rows")]
        if has_interval:
            agg_exprs.append(F.sum(F.when(interval_ok, 1).otherwise(0)).alias("after_interval"))
        if has_is_closed:
            agg_exprs.append(F.sum(F.when(interval_ok & closed_ok, 1).otherwise(0)).alias("after_closed"))

        stats_row = df.agg(*agg_exprs).collect()[0]
        total_rows = int(stats_row["total_rows"] or 0)
        current_count = total_rows

        if has_interval:
            after_interval = int(stats_row["after_interval"] or 0)
            dropped_interval = current_count - after_interval
            logger.info(
                "Filtered interval == '1m' on %s: kept %d rows, dropped %d non-1m rows.",
                source_desc,
                after_interval,
                dropped_interval,
            )
            current_count = after_interval

        if has_is_closed:
            after_closed = int(stats_row["after_closed"] or 0)
            dropped_closed = current_count - after_closed
            logger.info(
                "Filtered is_closed == true on %s: kept %d rows, dropped %d provisional/null rows.",
                source_desc,
                after_closed,
                dropped_closed,
            )
            current_count = after_closed

        before_dedup = current_count

    cleaned = df
    if has_interval:
        cleaned = cleaned.filter(F.col("interval") == F.lit("1m"))
    if has_is_closed:
        cleaned = cleaned.filter(F.col("is_closed") == F.lit(True))

    if not skip_dedup:
        order_cols = []
        if "event_time" in cleaned.columns:
            order_cols.append(F.col("event_time").desc_nulls_last())
        if "processed_at" in cleaned.columns:
            order_cols.append(F.col("processed_at").desc_nulls_last())

        if order_cols:
            dedup_window = Window.partitionBy("symbol", "open_time").orderBy(*order_cols)
            cleaned = (
                cleaned.withColumn("_loader_row_num", F.row_number().over(dedup_window))
                .filter(F.col("_loader_row_num") == 1)
                .drop("_loader_row_num")
            )
        else:
            cleaned = cleaned.dropDuplicates(["symbol", "open_time"])

        if log_stats:
            after_dedup = cleaned.count()
            dropped_dedup = before_dedup - after_dedup
            if dropped_dedup > 0:
                logger.info(
                    "Deduplicated (symbol, open_time) on %s: kept %d rows, dropped %d duplicate rows.",
                    source_desc,
                    after_dedup,
                    dropped_dedup,
                )
    elif log_stats:
        logger.info("Skipping (symbol, open_time) deduplication on %s (skip_dedup=True).", source_desc)

    return cleaned


def load_klines(
    spark: SparkSession,
    path: str,
    log_stats: bool = True,
    base_path: Optional[str] = None,
    merge_schema: bool = False,
    skip_dedup: bool = False,
) -> DataFrame:
    """
    Read a klines Parquet dataset and apply unified ML schema hardening rules.

    Args:
        spark: Active SparkSession.
        path: Local or HDFS path to the klines Parquet dataset (root or partition path).
        log_stats: If True (default), logs filter/deduplication counts.
        base_path: Optional Spark Parquet basePath to preserve partition columns.
            If omitted and `path` ends with Hive partition directories (key=value),
            basePath is inferred automatically.
        merge_schema: If True, enables Parquet schema merging and normalizes legacy
            columns via spark_schemas.normalize_klines_parquet_df when available.
        skip_dedup: If True, skips `(symbol, open_time)` deduplication shuffle.

    Returns:
        Cleaned PySpark DataFrame containing closed 1m klines.

    Raises:
        ValueError: If any required kline column is missing.
    """
    effective_base_path = base_path or _infer_partition_base_path(path)
    logger.info(
        "Reading klines Parquet from: %s (basePath=%s, mergeSchema=%s, skip_dedup=%s)",
        path,
        effective_base_path,
        merge_schema,
        skip_dedup,
    )
    reader = spark.read.format("parquet")
    if merge_schema:
        reader = reader.option("mergeSchema", "true")
    if effective_base_path:
        reader = reader.option("basePath", effective_base_path)
    raw_df = reader.load(path)
    if merge_schema and normalize_klines_parquet_df is not None and "close_time" in raw_df.columns:
        raw_df = normalize_klines_parquet_df(raw_df)
    return clean_klines(raw_df, source_desc=path, log_stats=log_stats, skip_dedup=skip_dedup)
