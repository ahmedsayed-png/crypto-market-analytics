"""
==============================================================================
spark/apps/spark_schemas.py
Centralized PySpark Schema Registry, Validation Rules, and Backward-Compatible
Parquet Normalization for Crypto Market Analytics.

Single source of truth for all Spark Batch and Structured Streaming jobs:
  1. Klines       (CANONICAL_KLINE_SPARK_SCHEMA + unified validation + legacy normalization)
  2. Trades       (TRADE_SPARK_SCHEMA)
  3. Order Book   (ORDER_BOOK_SPARK_SCHEMA)
  4. Ticker       (TICKER_SPARK_SCHEMA)
==============================================================================
"""

from typing import Optional

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

# ---------------------------------------------------------------------------
# 1. Klines Canonical Spark Schema (20 fields)
# ---------------------------------------------------------------------------
CANONICAL_KLINE_SPARK_SCHEMA = StructType([
    StructField("symbol", StringType(), True),
    StructField("interval", StringType(), True),
    StructField("open_time", LongType(), True),
    StructField("close_time", LongType(), True),
    StructField("open", DoubleType(), True),
    StructField("high", DoubleType(), True),
    StructField("low", DoubleType(), True),
    StructField("close", DoubleType(), True),
    StructField("volume", DoubleType(), True),
    StructField("quote_volume", DoubleType(), True),
    StructField("quote_asset_volume", DoubleType(), True),
    StructField("number_of_trades", LongType(), True),
    StructField("taker_buy_volume", DoubleType(), True),
    StructField("taker_buy_base_volume", DoubleType(), True),
    StructField("taker_buy_quote_volume", DoubleType(), True),
    StructField("is_closed", BooleanType(), True),
    StructField("event_time", LongType(), True),
    StructField("source", StringType(), True),
    StructField("data_source", StringType(), True),
    StructField("ingested_at", StringType(), True),
])

KLINE_PARQUET_COLUMNS = [
    "symbol", "interval", "open_time", "open_time_dt", "open", "high", "low", "close",
    "volume", "close_time", "close_time_dt", "quote_volume", "quote_asset_volume",
    "number_of_trades", "taker_buy_volume", "taker_buy_base_volume", "taker_buy_quote_volume",
    "is_closed", "event_time", "source", "data_source", "processed_at", "kline_date",
]


INTERVAL_DURATION_MS = {
    "1m": 60_000,
    "3m": 180_000,
    "5m": 300_000,
    "15m": 900_000,
    "30m": 1_800_000,
    "1h": 3_600_000,
    "2h": 7_200_000,
    "4h": 14_400_000,
    "6h": 21_600_000,
    "8h": 28_800_000,
    "12h": 43_200_000,
    "1d": 86_400_000,
}


def _interval_duration_ms_expr(col_prefix: str = "kline") -> Column:
    """Map candle interval string (defaulting NULL to '1m') to duration in milliseconds."""
    p = f"{col_prefix}." if col_prefix else ""
    interval_col = F.lower(F.trim(F.coalesce(F.col(f"{p}interval"), F.lit("1m"))))
    expr = F.lit(None).cast(LongType())
    for name, ms in INTERVAL_DURATION_MS.items():
        expr = F.when(interval_col == F.lit(name), F.lit(ms)).otherwise(expr)
    return expr


def get_kline_validity_expr(col_prefix: str = "kline") -> Column:
    """
    Unified Kline validation rules applied identically to Historical Batch and Streaming:
      - symbol must be non-null and non-empty
      - interval must be supported and open_time must align to the interval boundary
      - open_time > 0 and close_time >= open_time
      - open, high, low, close must be strictly positive (> 0)
      - high >= low, high >= open, high >= close, low <= open, low <= close
      - volume, quote_volume (or quote_asset_volume), number_of_trades >= 0 (allows 0-volume candles)
    """
    p = f"{col_prefix}." if col_prefix else ""
    qvol = F.coalesce(F.col(f"{p}quote_volume"), F.col(f"{p}quote_asset_volume"))
    interval_ms = _interval_duration_ms_expr(col_prefix)
    return (
        F.col(f"{p}symbol").isNotNull()
        & (F.length(F.trim(F.col(f"{p}symbol"))) > 0)
        & F.col(f"{p}open_time").isNotNull()
        & (F.col(f"{p}open_time") > 0)
        & interval_ms.isNotNull()
        & ((F.col(f"{p}open_time") % interval_ms) == 0)
        & F.col(f"{p}close_time").isNotNull()
        & (F.col(f"{p}close_time") >= F.col(f"{p}open_time"))
        & F.col(f"{p}open").isNotNull()
        & (F.col(f"{p}open") > 0)
        & F.col(f"{p}high").isNotNull()
        & (F.col(f"{p}high") > 0)
        & (F.col(f"{p}high") >= F.col(f"{p}low"))
        & (F.col(f"{p}high") >= F.col(f"{p}open"))
        & (F.col(f"{p}high") >= F.col(f"{p}close"))
        & F.col(f"{p}low").isNotNull()
        & (F.col(f"{p}low") > 0)
        & (F.col(f"{p}low") <= F.col(f"{p}open"))
        & (F.col(f"{p}low") <= F.col(f"{p}close"))
        & F.col(f"{p}close").isNotNull()
        & (F.col(f"{p}close") > 0)
        & F.col(f"{p}volume").isNotNull()
        & (F.col(f"{p}volume") >= 0)
        & qvol.isNotNull()
        & (qvol >= 0)
        & F.col(f"{p}number_of_trades").isNotNull()
        & (F.col(f"{p}number_of_trades") >= 0)
    )


def get_kline_rejection_reason_expr(col_prefix: str = "kline") -> Column:
    """Derive human-readable rejection reason for quarantined Kline records."""
    p = f"{col_prefix}." if col_prefix else ""
    interval_ms = _interval_duration_ms_expr(col_prefix)
    return (
        F.when(F.col(col_prefix).isNull(), F.lit("MALFORMED_JSON_PAYLOAD"))
        .when(F.col(f"{p}symbol").isNull() | (F.length(F.trim(F.col(f"{p}symbol"))) == 0), F.lit("MISSING_SYMBOL"))
        .when(F.col(f"{p}open_time").isNull() | (F.col(f"{p}open_time") <= 0), F.lit("INVALID_OPEN_TIME"))
        .when(interval_ms.isNull(), F.lit("UNSUPPORTED_INTERVAL"))
        .when((F.col(f"{p}open_time") % interval_ms) != 0, F.lit("UNALIGNED_OPEN_TIME"))
        .when(F.col(f"{p}close_time").isNull() | (F.col(f"{p}close_time") < F.col(f"{p}open_time")), F.lit("CLOSE_TIME_BEFORE_OPEN_TIME"))
        .when(F.col(f"{p}open").isNull() | (F.col(f"{p}open") <= 0), F.lit("NON_POSITIVE_OPEN_PRICE"))
        .when(F.col(f"{p}low").isNull() | (F.col(f"{p}low") <= 0), F.lit("NON_POSITIVE_LOW_PRICE"))
        .when(F.col(f"{p}close").isNull() | (F.col(f"{p}close") <= 0), F.lit("NON_POSITIVE_CLOSE_PRICE"))
        .when(F.col(f"{p}high").isNull() | (F.col(f"{p}high") < F.col(f"{p}low")), F.lit("HIGH_LESS_THAN_LOW"))
        .when((F.col(f"{p}high") < F.col(f"{p}open")) | (F.col(f"{p}high") < F.col(f"{p}close")), F.lit("HIGH_BOUND_VIOLATION"))
        .when((F.col(f"{p}low") > F.col(f"{p}open")) | (F.col(f"{p}low") > F.col(f"{p}close")), F.lit("LOW_BOUND_VIOLATION"))
        .when(F.col(f"{p}volume").isNull() | (F.col(f"{p}volume") < 0), F.lit("NEGATIVE_VOLUME"))
        .otherwise(F.lit("GENERAL_VALIDATION_FAILURE"))
    )


def normalize_klines_parquet_df(df: DataFrame) -> DataFrame:
    """
    Backward-compatible normalization layer for HDFS Klines Parquet datasets.
    Safely bridges legacy 16-column historical partitions with the 20-column canonical schema
    without inventing values or requiring destructive rewrites.
    """
    cols = set(df.columns)

    if "interval" not in cols:
        df = df.withColumn("interval", F.lit("1m"))

    if "quote_volume" not in cols:
        if "quote_asset_volume" in cols:
            df = df.withColumn("quote_volume", F.col("quote_asset_volume"))
        else:
            df = df.withColumn("quote_volume", F.lit(None).cast(DoubleType()))

    if "quote_asset_volume" not in cols:
        df = df.withColumn("quote_asset_volume", F.col("quote_volume"))

    if "taker_buy_volume" not in cols:
        if "taker_buy_base_volume" in cols:
            df = df.withColumn("taker_buy_volume", F.col("taker_buy_base_volume"))
        else:
            df = df.withColumn("taker_buy_volume", F.lit(None).cast(DoubleType()))

    if "taker_buy_base_volume" not in cols:
        df = df.withColumn("taker_buy_base_volume", F.col("taker_buy_volume"))

    if "is_closed" not in cols:
        # Legacy historical partitions were ingested via REST /api/v3/klines (completed candles)
        df = df.withColumn("is_closed", F.lit(True))

    if "event_time" not in cols:
        df = df.withColumn("event_time", F.col("close_time"))

    if "source" not in cols:
        if "data_source" in cols:
            df = df.withColumn("source", F.coalesce(F.col("data_source"), F.lit("historical")))
        else:
            df = df.withColumn("source", F.lit("historical"))

    if "data_source" not in cols:
        df = df.withColumn("data_source", F.col("source"))

    return df


def read_klines_parquet(spark: SparkSession, path: str, merge_schema: bool = False) -> DataFrame:
    """Read Klines Parquet from HDFS and normalize to the canonical schema."""
    reader = spark.read.format("parquet")
    if merge_schema:
        reader = reader.option("mergeSchema", "true")
    return normalize_klines_parquet_df(reader.load(path))


# ---------------------------------------------------------------------------
# 2. Trades Canonical Spark Schema
# ---------------------------------------------------------------------------
TRADE_SPARK_SCHEMA = StructType([
    StructField("symbol", StringType(), True),
    StructField("trade_type", StringType(), True),
    StructField("trade_id", LongType(), True),
    StructField("raw_trade_id", LongType(), True),
    StructField("aggregate_trade_id", LongType(), True),
    StructField("first_trade_id", LongType(), True),
    StructField("last_trade_id", LongType(), True),
    StructField("price", DoubleType(), True),
    StructField("quantity", DoubleType(), True),
    StructField("quote_quantity", DoubleType(), True),
    StructField("trade_time", LongType(), True),
    StructField("is_buyer_maker", BooleanType(), True),
    StructField("source", StringType(), True),
    StructField("data_source", StringType(), True),
    StructField("received_at", StringType(), True),
    StructField("ingested_at", StringType(), True),
])


# ---------------------------------------------------------------------------
# 3. Order Book Canonical Spark Schema
# ---------------------------------------------------------------------------
ORDER_BOOK_SPARK_SCHEMA = StructType([
    StructField("symbol", StringType(), True),
    StructField("source", StringType(), True),
    StructField("data_source", StringType(), True),
    StructField("received_at", StringType(), True),
    StructField("ingested_at", StringType(), True),
    StructField("last_update_id", LongType(), True),
    StructField("levels", IntegerType(), True),
    StructField("bids", ArrayType(ArrayType(DoubleType())), True),
    StructField("asks", ArrayType(ArrayType(DoubleType())), True),
])


# ---------------------------------------------------------------------------
# 4. Ticker Canonical Spark Schema
# ---------------------------------------------------------------------------
TICKER_SPARK_SCHEMA = StructType([
    StructField("symbol", StringType(), True),
    StructField("source", StringType(), True),
    StructField("data_source", StringType(), True),
    StructField("received_at", StringType(), True),
    StructField("ingested_at", StringType(), True),
    StructField("price_change", DoubleType(), True),
    StructField("price_change_pct", DoubleType(), True),
    StructField("weighted_avg_price", DoubleType(), True),
    StructField("open_price", DoubleType(), True),
    StructField("high_price", DoubleType(), True),
    StructField("low_price", DoubleType(), True),
    StructField("last_price", DoubleType(), True),
    StructField("volume", DoubleType(), True),
    StructField("quote_volume", DoubleType(), True),
    StructField("open_time", LongType(), True),
    StructField("close_time", LongType(), True),
    StructField("count", LongType(), True),
])
