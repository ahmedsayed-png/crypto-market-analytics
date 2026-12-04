"""
==============================================================================
tests/ml/test_loader.py
Unit tests for hardened kline Parquet loading (spark/apps/ml/loader.py).

Validates:
  1. Teammate unified schema (extra columns, no `ingested_at`) with:
     - 5m rows mixed with 1m rows (only 1m kept; dropped count logged)
     - provisional (`is_closed=False`) updates followed by a closed row
     - duplicate closed rows with differing `event_time` (latest kept)
     - exact duplicate closed row
  2. Labels and all 25 features computed after `load_klines` on the dirty
     unified-schema Parquet exactly equal those computed on the same clean
     data stored in the legacy sample schema.
  3. Legacy sample schema (no `interval`, `is_closed`, `event_time`,
     `processed_at`) loads cleanly through `load_klines`.
  4. Missing required columns raise a clear ValueError naming the missing cols.
==============================================================================
"""

from datetime import datetime, timezone
import logging
import math
import os
import sys
from typing import Any, Dict, List

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyspark.sql import SparkSession

# Ensure repo root is available
REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from spark.apps.ml.features import FEATURE_COLUMNS, add_features
from spark.apps.ml.labels import MS_PER_MINUTE, add_labels
from spark.apps.ml.loader import REQUIRED_KLINE_COLUMNS, clean_klines, load_klines
from spark.apps.ml.spark_session import get_spark_session


UNIFIED_ARROW_SCHEMA = pa.schema([
    ("symbol", pa.string()),
    ("interval", pa.string()),
    ("open_time", pa.int64()),
    ("open_time_dt", pa.timestamp("ms", tz="UTC")),
    ("open", pa.float64()),
    ("high", pa.float64()),
    ("low", pa.float64()),
    ("close", pa.float64()),
    ("volume", pa.float64()),
    ("close_time", pa.int64()),
    ("close_time_dt", pa.timestamp("ms", tz="UTC")),
    ("quote_volume", pa.float64()),
    ("quote_asset_volume", pa.float64()),
    ("number_of_trades", pa.int64()),
    ("taker_buy_volume", pa.float64()),
    ("taker_buy_base_volume", pa.float64()),
    ("taker_buy_quote_volume", pa.float64()),
    ("is_closed", pa.bool_()),
    ("event_time", pa.int64()),
    ("data_source", pa.string()),
    ("processed_at", pa.timestamp("ms", tz="UTC")),
    ("kline_date", pa.string()),
])

LEGACY_SAMPLE_ARROW_SCHEMA = pa.schema([
    ("open_time", pa.int64()),
    ("symbol", pa.string()),
    ("open", pa.float64()),
    ("high", pa.float64()),
    ("low", pa.float64()),
    ("close", pa.float64()),
    ("volume", pa.float64()),
    ("close_time", pa.int64()),
    ("quote_asset_volume", pa.float64()),
    ("number_of_trades", pa.int64()),
    ("taker_buy_base_volume", pa.float64()),
    ("taker_buy_quote_volume", pa.float64()),
    ("data_source", pa.string()),
    ("ingested_at", pa.string()),
    ("open_time_dt", pa.timestamp("ms", tz="UTC")),
    ("close_time_dt", pa.timestamp("ms", tz="UTC")),
    ("kline_date", pa.string()),
])


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    """Session-scoped SparkSession configured for fast local testing."""
    session = get_spark_session(
        app_name="TestLoaderSuite",
        master="local[2]",
        log_level="ERROR",
    )
    yield session
    session.stop()


def _make_clean_bars(n_bars: int = 80, base_time_ms: int = 1_700_000_000_000) -> List[Dict[str, Any]]:
    """Generate deterministic clean 1m bars for BTCUSDT."""
    bars: List[Dict[str, Any]] = []
    for i in range(n_bars):
        open_ms = base_time_ms + i * MS_PER_MINUTE
        close_ms = open_ms + MS_PER_MINUTE - 1
        base_price = 50000.0 + 10.0 * i + 25.0 * math.sin(i / 5.0)
        o_px = base_price
        c_px = base_price + (4.0 if i % 2 == 0 else -3.0)
        h_px = max(o_px, c_px) + 5.0
        l_px = min(o_px, c_px) - 5.0
        vol = 100.0 + (i % 10) * 5.0
        q_vol = vol * c_px
        tb_vol = vol * 0.55
        tb_q_vol = tb_vol * c_px
        bars.append({
            "symbol": "BTCUSDT",
            "open_time": open_ms,
            "close_time": close_ms,
            "open": o_px,
            "high": h_px,
            "low": l_px,
            "close": c_px,
            "volume": vol,
            "quote_asset_volume": q_vol,
            "number_of_trades": 500 + i,
            "taker_buy_base_volume": tb_vol,
            "taker_buy_quote_volume": tb_q_vol,
        })
    return bars


def _to_legacy_record(bar: Dict[str, Any]) -> Dict[str, Any]:
    open_dt = datetime.fromtimestamp(bar["open_time"] / 1000.0, tz=timezone.utc)
    close_dt = datetime.fromtimestamp(bar["close_time"] / 1000.0, tz=timezone.utc)
    return {
        "open_time": bar["open_time"],
        "symbol": bar["symbol"],
        "open": bar["open"],
        "high": bar["high"],
        "low": bar["low"],
        "close": bar["close"],
        "volume": bar["volume"],
        "close_time": bar["close_time"],
        "quote_asset_volume": bar["quote_asset_volume"],
        "number_of_trades": bar["number_of_trades"],
        "taker_buy_base_volume": bar["taker_buy_base_volume"],
        "taker_buy_quote_volume": bar["taker_buy_quote_volume"],
        "data_source": "historical",
        "ingested_at": "2026-01-01T00:00:00+00:00",
        "open_time_dt": open_dt,
        "close_time_dt": close_dt,
        "kline_date": open_dt.date().isoformat(),
    }


def _to_unified_record(
    bar: Dict[str, Any],
    interval: str = "1m",
    is_closed: bool = True,
    event_time_offset_ms: int = 0,
    processed_at_offset_s: int = 0,
) -> Dict[str, Any]:
    open_dt = datetime.fromtimestamp(bar["open_time"] / 1000.0, tz=timezone.utc)
    close_dt = datetime.fromtimestamp(bar["close_time"] / 1000.0, tz=timezone.utc)
    proc_dt = datetime.fromtimestamp(
        (bar["close_time"] / 1000.0) + 1.0 + processed_at_offset_s,
        tz=timezone.utc,
    )
    return {
        "symbol": bar["symbol"],
        "interval": interval,
        "open_time": bar["open_time"],
        "open_time_dt": open_dt,
        "open": bar["open"],
        "high": bar["high"],
        "low": bar["low"],
        "close": bar["close"],
        "volume": bar["volume"],
        "close_time": bar["close_time"],
        "close_time_dt": close_dt,
        "quote_volume": bar["quote_asset_volume"],
        "quote_asset_volume": bar["quote_asset_volume"],
        "number_of_trades": bar["number_of_trades"],
        "taker_buy_volume": bar["taker_buy_base_volume"],
        "taker_buy_base_volume": bar["taker_buy_base_volume"],
        "taker_buy_quote_volume": bar["taker_buy_quote_volume"],
        "is_closed": is_closed,
        "event_time": bar["close_time"] + event_time_offset_ms,
        "data_source": "realtime",
        "processed_at": proc_dt,
        "kline_date": open_dt.date().isoformat(),
    }


class TestLoadKlines:
    """Tests for load_klines and clean_klines schema hardening."""

    def test_unified_schema_filtering_dedup_matches_legacy_sample_schema(
        self,
        spark: SparkSession,
        tmp_path: Any,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """
        Unified schema fixture with:
          - 80 clean 1m closed bars
          - 3 extra 5m rows
          - 2 provisional (is_closed=False) updates for bar 10 with corrupted prices
          - 1 stale closed duplicate for bar 20 (earlier event_time, corrupted price)
          - 1 exact duplicate of closed bar 30
        After load_klines, features and labels must exactly equal those computed
        on the 80 clean bars stored in the legacy sample schema.
        """
        clean_bars = _make_clean_bars(n_bars=80)

        # Build legacy sample Parquet (has ingested_at; no interval/is_closed/event_time/processed_at)
        legacy_records = [_to_legacy_record(b) for b in clean_bars]
        legacy_path = str(tmp_path / "legacy_klines.parquet")
        pq.write_table(
            pa.Table.from_pylist(legacy_records, schema=LEGACY_SAMPLE_ARROW_SCHEMA),
            legacy_path,
        )

        # Build dirty unified-schema Parquet (NO ingested_at)
        unified_records: List[Dict[str, Any]] = []
        for b in clean_bars:
            unified_records.append(_to_unified_record(b, interval="1m", is_closed=True))

        # Inject 5m rows mixed with 1m rows
        for idx in (0, 5, 10):
            bar_5m = dict(clean_bars[idx])
            bar_5m["close"] = 99999.0
            unified_records.append(_to_unified_record(bar_5m, interval="5m", is_closed=True))

        # Inject provisional duplicates (is_closed=False) before/after closed bar 10
        prov_a = dict(clean_bars[10])
        prov_a["close"] = 12345.0
        prov_a["volume"] = 1.0
        unified_records.append(
            _to_unified_record(prov_a, interval="1m", is_closed=False, event_time_offset_ms=-30_000)
        )
        prov_b = dict(clean_bars[10])
        prov_b["close"] = 12346.0
        prov_b["volume"] = 2.0
        unified_records.append(
            _to_unified_record(prov_b, interval="1m", is_closed=False, event_time_offset_ms=10_000)
        )

        # Inject stale closed duplicate for bar 20 with older event_time and corrupted close
        stale_closed = dict(clean_bars[20])
        stale_closed["close"] = 11111.0
        unified_records.append(
            _to_unified_record(
                stale_closed,
                interval="1m",
                is_closed=True,
                event_time_offset_ms=-5_000,
                processed_at_offset_s=-5,
            )
        )

        # Inject exact duplicate of closed bar 30
        unified_records.append(_to_unified_record(clean_bars[30], interval="1m", is_closed=True))

        unified_path = str(tmp_path / "unified_klines.parquet")
        pq.write_table(
            pa.Table.from_pylist(unified_records, schema=UNIFIED_ARROW_SCHEMA),
            unified_path,
        )

        with caplog.at_level(logging.INFO, logger="crypto_ml_loader"):
            df_unified = load_klines(spark, unified_path)
            df_legacy = load_klines(spark, legacy_path)

        # Confirm interval drop was logged
        assert any("dropped 3 non-1m rows" in rec.message for rec in caplog.records)

        # Both must have exactly 80 clean 1m closed rows
        assert df_unified.count() == 80
        assert df_legacy.count() == 80
        assert "ingested_at" not in df_unified.columns

        # Compute features and labels on both and assert exact equality
        feat_unified = add_labels(add_features(df_unified, drop_nulls=False), horizons=(5, 15))
        feat_legacy = add_labels(add_features(df_legacy, drop_nulls=False), horizons=(5, 15))

        compare_cols = (
            ["symbol", "open_time", "close"]
            + list(FEATURE_COLUMNS)
            + ["future_return_5m", "target_direction_5m", "future_return_15m", "target_direction_15m"]
        )

        rows_u = feat_unified.select(*compare_cols).orderBy("symbol", "open_time").collect()
        rows_l = feat_legacy.select(*compare_cols).orderBy("symbol", "open_time").collect()

        assert len(rows_u) == len(rows_l) == 80
        for ru, rl in zip(rows_u, rows_l):
            for col in compare_cols:
                vu, vl = ru[col], rl[col]
                if vu is None or vl is None:
                    assert vu is None and vl is None, f"Null mismatch on {col}: {vu} vs {vl}"
                elif isinstance(vu, float):
                    assert math.isclose(vu, vl, rel_tol=1e-12, abs_tol=1e-12), (
                        f"Float mismatch on {col} at open_time={ru['open_time']}: {vu} vs {vl}"
                    )
                else:
                    assert vu == vl, f"Value mismatch on {col}: {vu} vs {vl}"

    def test_missing_required_column_fails_loudly(
        self,
        spark: SparkSession,
        tmp_path: Any,
    ) -> None:
        """Dropping any required column must raise ValueError naming it."""
        clean_bars = _make_clean_bars(n_bars=5)
        records = [_to_legacy_record(b) for b in clean_bars]
        for r in records:
            del r["taker_buy_base_volume"]

        schema_missing = pa.schema(
            [f for f in LEGACY_SAMPLE_ARROW_SCHEMA if f.name != "taker_buy_base_volume"]
        )
        bad_path = str(tmp_path / "missing_col.parquet")
        pq.write_table(pa.Table.from_pylist(records, schema=schema_missing), bad_path)

        with pytest.raises(ValueError, match="taker_buy_base_volume"):
            load_klines(spark, bad_path)

    def test_minimal_required_columns_only_succeeds(
        self,
        spark: SparkSession,
        tmp_path: Any,
    ) -> None:
        """
        Dataset with ONLY REQUIRED_KLINE_COLUMNS (no ingested_at, data_source,
        interval, is_closed, event_time, processed_at) must load cleanly.
        """
        clean_bars = _make_clean_bars(n_bars=5)
        minimal_records = [
            {k: b[k] for k in REQUIRED_KLINE_COLUMNS}
            for b in clean_bars
        ]
        minimal_schema = pa.schema([
            ("symbol", pa.string()),
            ("open_time", pa.int64()),
            ("open", pa.float64()),
            ("high", pa.float64()),
            ("low", pa.float64()),
            ("close", pa.float64()),
            ("volume", pa.float64()),
            ("number_of_trades", pa.int64()),
            ("taker_buy_base_volume", pa.float64()),
        ])
        min_path = str(tmp_path / "minimal_klines.parquet")
        pq.write_table(pa.Table.from_pylist(minimal_records, schema=minimal_schema), min_path)

        df = load_klines(spark, min_path)
        assert df.count() == 5

    def test_single_partition_preserves_symbol_via_inferred_base_path(
        self,
        spark: SparkSession,
        tmp_path: Any,
    ) -> None:
        """Reading a single symbol=X/kline_date=Y partition must preserve `symbol`."""
        clean_bars = _make_clean_bars(n_bars=4)
        part_dir = tmp_path / "klines" / "symbol=BTCUSDT" / "kline_date=2026-12-02"
        part_dir.mkdir(parents=True)
        # Write without `symbol` column inside the physical parquet file (Hive partition)
        records = [
            {k: r[k] for k in REQUIRED_KLINE_COLUMNS if k != "symbol"}
            for r in (_to_legacy_record(b) for b in clean_bars)
        ]
        schema_no_sym = pa.schema([
            ("open_time", pa.int64()),
            ("open", pa.float64()),
            ("high", pa.float64()),
            ("low", pa.float64()),
            ("close", pa.float64()),
            ("volume", pa.float64()),
            ("number_of_trades", pa.int64()),
            ("taker_buy_base_volume", pa.float64()),
        ])
        pq.write_table(pa.Table.from_pylist(records, schema=schema_no_sym), str(part_dir / "part-0.parquet"))

        df = load_klines(spark, str(part_dir), log_stats=False, merge_schema=True, skip_dedup=True)
        assert "symbol" in df.columns
        assert df.count() == 4
        assert {r["symbol"] for r in df.select("symbol").collect()} == {"BTCUSDT"}

    def test_skip_dedup_preserves_rows_without_shuffle(
        self,
        spark: SparkSession,
        tmp_path: Any,
    ) -> None:
        """skip_dedup=True must skip Window/dropDuplicates shuffle."""
        clean_bars = _make_clean_bars(n_bars=3)
        records = [_to_legacy_record(b) for b in clean_bars]
        records.append(dict(records[0]))  # duplicate row
        dup_path = str(tmp_path / "dups.parquet")
        pq.write_table(pa.Table.from_pylist(records, schema=LEGACY_SAMPLE_ARROW_SCHEMA), dup_path)

        df_no_dedup = load_klines(spark, dup_path, log_stats=False, skip_dedup=True)
        assert "Window" not in df_no_dedup._jdf.queryExecution().simpleString()
        assert df_no_dedup.count() == 4

        df_dedup = load_klines(spark, dup_path, log_stats=False, skip_dedup=False)
        assert df_dedup.count() == 3
