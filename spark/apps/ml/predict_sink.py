"""
==============================================================================
spark/apps/ml/predict_sink.py
Idempotent, opt-in PostgreSQL Data Warehouse sink for Spark ML predictions.

Target table (postgres-dw/init.sql):
  fact_predictions (
      prediction_id           BIGSERIAL PRIMARY KEY,
      open_time               TIMESTAMP NOT NULL,
      symbol                  VARCHAR(20) NOT NULL,
      current_close           NUMERIC(18, 8) NOT NULL,
      predicted_direction     VARCHAR(10) NOT NULL,
      prediction_probability  NUMERIC(6, 4) NOT NULL,
      model_version           VARCHAR(32) NOT NULL,
      created_at              TIMESTAMP DEFAULT NOW()
  )

Safety & Idempotency Guarantees:
  1. Explicit opt-in: `publish=False` by default (dry-run validation only).
  2. Fail-closed validation: invalid/null predictions raise ValueError rather than
     being silently dropped.
  3. Single-transaction atomic write with `pg_advisory_xact_lock` + staging
     temp table + `NOT EXISTS` anti-join on `(symbol, open_time, model_version)`,
     preventing duplicates even without a DB UNIQUE constraint.
==============================================================================
"""

import argparse
from datetime import datetime, timezone
from decimal import Decimal, ROUND_HALF_UP
import logging
import math
import os
import sys
from typing import Any, Dict, List, Optional, Sequence, Tuple

import pandas as pd

APPS_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
REPO_ROOT = os.path.abspath(os.path.join(APPS_DIR, "..", ".."))
for _p in (REPO_ROOT, APPS_DIR):
    if _p not in sys.path:
        sys.path.insert(0, _p)

try:
    from spark.apps.ml.artifacts import is_remote_uri, read_predictions_parquet
    from spark.apps.ml.spark_session import get_spark_session
except ImportError:
    from ml.artifacts import is_remote_uri, read_predictions_parquet
    from ml.spark_session import get_spark_session

logger = logging.getLogger("crypto_ml_predict_sink")

REQUIRED_INPUT_COLUMNS: Tuple[str, ...] = (
    "symbol",
    "open_time",
    "horizon_min",
    "model_name",
    "prediction",
    "p_up",
    "current_close",
)


def format_model_version(
    model_name: str,
    horizon_min: int,
    version_tag: Optional[str] = None,
) -> str:
    """
    Build a deterministic model_version identifier fitting VARCHAR(32).
    Example: 'logreg_5m_v1' or 'logreg_5m'.
    """
    name = str(model_name).strip().lower()
    if not name:
        raise ValueError("model_name cannot be empty")
    h = int(horizon_min)
    if h <= 0:
        raise ValueError(f"horizon_min must be positive, got {horizon_min}")
    raw = f"{name}_{h}m_{version_tag.strip()}" if (version_tag and version_tag.strip()) else f"{name}_{h}m"
    if len(raw) > 32:
        raise ValueError(
            f"Constructed model_version '{raw}' exceeds VARCHAR(32) limit ({len(raw)} chars). "
            "Use a shorter version_tag."
        )
    return raw


def _to_utc_naive_datetime(open_time_val: Any, open_time_dt_val: Any = None) -> datetime:
    """Convert epoch-ms integer (or timestamp) to naive UTC datetime for PostgreSQL TIMESTAMP."""
    if open_time_val is not None and not pd.isna(open_time_val):
        ms = int(open_time_val)
        if ms <= 0:
            raise ValueError(f"open_time must be positive epoch ms, got {ms}")
        return datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc).replace(tzinfo=None)
    if open_time_dt_val is not None and not pd.isna(open_time_dt_val):
        ts = pd.Timestamp(open_time_dt_val)
        if ts.tzinfo is not None:
            ts = ts.tz_convert("UTC").tz_localize(None)
        return ts.to_pydatetime()
    raise ValueError("Both open_time and open_time_dt are null/missing")


def map_predictions_for_dw(
    df: pd.DataFrame,
    version_tag: Optional[str] = None,
) -> List[Tuple[datetime, str, Decimal, str, Decimal, str]]:
    """
    Validate and map a model-agnostic predictions DataFrame to `fact_predictions` tuples:
      (open_time, symbol, current_close, predicted_direction, prediction_probability, model_version)

    Raises:
        ValueError: If required columns are missing, any row is invalid, or
            conflicting duplicate keys exist in the same batch.
    """
    missing = sorted(set(REQUIRED_INPUT_COLUMNS) - set(df.columns))
    if missing:
        raise ValueError(f"Predictions DataFrame missing required columns: {missing}")

    if df.empty:
        return []

    has_dt = "open_time_dt" in df.columns
    seen: Dict[Tuple[str, datetime, str], Tuple[datetime, str, Decimal, str, Decimal, str]] = {}

    for idx, row in df.iterrows():
        sym_raw = row["symbol"]
        if sym_raw is None or pd.isna(sym_raw) or not str(sym_raw).strip():
            raise ValueError(f"Row {idx}: invalid symbol {sym_raw!r}")
        symbol = str(sym_raw).strip().upper()
        if len(symbol) > 20:
            raise ValueError(f"Row {idx}: symbol '{symbol}' exceeds VARCHAR(20)")

        open_dt = _to_utc_naive_datetime(
            row["open_time"],
            row["open_time_dt"] if has_dt else None,
        )

        close_raw = row["current_close"]
        if close_raw is None or pd.isna(close_raw) or not math.isfinite(float(close_raw)) or float(close_raw) <= 0.0:
            raise ValueError(f"Row {idx} ({symbol}): invalid current_close {close_raw!r}")
        current_close = Decimal(str(float(close_raw))).quantize(Decimal("0.00000001"), rounding=ROUND_HALF_UP)

        pred_raw = row["prediction"]
        if pred_raw is None or pd.isna(pred_raw) or isinstance(pred_raw, bool):
            raise ValueError(f"Row {idx} ({symbol}): invalid prediction {pred_raw!r}")
        pred_float = float(pred_raw)
        if pred_float not in (0.0, 1.0):
            raise ValueError(f"Row {idx} ({symbol}): prediction must be 0 or 1, got {pred_raw!r}")
        pred_int = int(pred_float)
        predicted_direction = "UP" if pred_int == 1 else "DOWN"

        p_up_raw = row["p_up"]
        if p_up_raw is None or pd.isna(p_up_raw) or not math.isfinite(float(p_up_raw)):
            raise ValueError(f"Row {idx} ({symbol}): invalid p_up {p_up_raw!r}")
        p_up = float(p_up_raw)
        if p_up < 0.0 or p_up > 1.0:
            raise ValueError(f"Row {idx} ({symbol}): p_up must be in [0.0, 1.0], got {p_up}")
        prob_val = p_up if pred_int == 1 else (1.0 - p_up)
        prediction_probability = Decimal(str(prob_val)).quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP)

        model_ver = format_model_version(
            model_name=str(row["model_name"]),
            horizon_min=int(row["horizon_min"]),
            version_tag=version_tag,
        )

        record = (open_dt, symbol, current_close, predicted_direction, prediction_probability, model_ver)
        key = (symbol, open_dt, model_ver)
        if key in seen and seen[key] != record:
            raise ValueError(f"Conflicting duplicate prediction in batch for key {key}")
        seen[key] = record

    return list(seen.values())


def publish_predictions(
    predictions_df: pd.DataFrame,
    pg_config: Optional[Dict[str, Any]] = None,
    version_tag: Optional[str] = None,
    publish: bool = False,
) -> Dict[str, Any]:
    """
    Validate and (only when `publish=True`) idempotently insert predictions into
    `fact_predictions` inside a single atomic PostgreSQL transaction.
    """
    records = map_predictions_for_dw(predictions_df, version_tag=version_tag)
    metrics: Dict[str, Any] = {
        "published": bool(publish),
        "validated_rows": len(records),
        "inserted_rows": 0,
        "skipped_existing_rows": 0,
    }

    if not publish:
        logger.info("Prediction publishing disabled (publish=False). Validated %d rows (dry-run).", len(records))
        return metrics

    if not records:
        logger.info("No prediction rows to publish.")
        return metrics

    if pg_config is None:
        pg_config = {
            "host": os.environ.get("POSTGRES_DW_HOST", "postgres-dw"),
            "port": int(os.environ.get("POSTGRES_DW_PORT", "5432")),
            "dbname": os.environ.get("POSTGRES_DW_DB", "crypto_dw"),
            "user": os.environ.get("POSTGRES_DW_USER", "crypto_admin"),
            "password": os.environ.get("POSTGRES_DW_PASSWORD", "crypto_secure_password_123"),
        }

    import psycopg2
    from psycopg2.extras import execute_values

    conn = psycopg2.connect(**pg_config)
    conn.autocommit = False
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_xact_lock(hashtext('fact_predictions_sink'))")
            cur.execute(
                """
                CREATE TEMP TABLE _tmp_fact_predictions (
                    open_time               TIMESTAMP NOT NULL,
                    symbol                  VARCHAR(20) NOT NULL,
                    current_close           NUMERIC(18, 8) NOT NULL,
                    predicted_direction     VARCHAR(10) NOT NULL,
                    prediction_probability  NUMERIC(6, 4) NOT NULL,
                    model_version           VARCHAR(32) NOT NULL
                ) ON COMMIT DROP
                """
            )
            execute_values(
                cur,
                """
                INSERT INTO _tmp_fact_predictions (
                    open_time, symbol, current_close,
                    predicted_direction, prediction_probability, model_version
                ) VALUES %s
                """,
                records,
                page_size=1000,
            )
            cur.execute(
                """
                INSERT INTO fact_predictions (
                    open_time, symbol, current_close,
                    predicted_direction, prediction_probability, model_version
                )
                SELECT t.open_time, t.symbol, t.current_close,
                       t.predicted_direction, t.prediction_probability, t.model_version
                FROM _tmp_fact_predictions t
                WHERE NOT EXISTS (
                    SELECT 1 FROM fact_predictions f
                    WHERE f.symbol = t.symbol
                      AND f.open_time = t.open_time
                      AND f.model_version = t.model_version
                )
                """
            )
            inserted = int(cur.rowcount or 0)
        conn.commit()
        metrics["inserted_rows"] = inserted
        metrics["skipped_existing_rows"] = len(records) - inserted
        logger.info(
            "Published %d predictions to fact_predictions (%d already existed, skipped).",
            inserted,
            metrics["skipped_existing_rows"],
        )
        return metrics
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Idempotent PostgreSQL Sink for ML Predictions")
    parser.add_argument("--predictions-path", required=True, help="Path or HDFS URI to test_predictions.parquet")
    parser.add_argument("--version-tag", default=None, help="Optional version tag appended to model_version")
    parser.add_argument(
        "--publish",
        action="store_true",
        default=False,
        help="Explicit opt-in to write predictions to PostgreSQL (default: dry-run)",
    )
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] [%(name)s]: %(message)s")

    spark = None
    try:
        if is_remote_uri(args.predictions_path):
            spark = get_spark_session(app_name="CryptoMLPredictSink")
        df = read_predictions_parquet(args.predictions_path, spark=spark)
        result = publish_predictions(df, version_tag=args.version_tag, publish=args.publish)
        logger.info("Prediction sink summary: %s", result)
    finally:
        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    main()
