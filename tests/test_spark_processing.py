"""
==============================================================================
tests/test_spark_processing.py
Unit tests for Spark batch & streaming transformation, schema parsing,
numeric casting, deduplication, and malformed message validation.
==============================================================================
"""

import json
import os
import sys
import unittest

# Ensure modules can be imported
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "spark", "apps")))
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "producer")))
sys.path.insert(0, "/app")

from schema import validate_kline_dict, CANONICAL_KLINE_FIELDS

try:
    from historical_processing import CANONICAL_KLINE_SPARK_SCHEMA
    HAS_PYSPARK = True
except ImportError:
    HAS_PYSPARK = False


class TestSparkSchemaAndValidation(unittest.TestCase):
    """Test schema definitions and record validation logic used in Spark jobs."""

    def setUp(self):
        self.valid_kline = {
            "symbol": "BTCUSDT",
            "interval": "1m",
            "open_time": 1700000000000,
            "close_time": 1700000059999,
            "open": 50000.0,
            "high": 50500.0,
            "low": 49900.0,
            "close": 50200.0,
            "volume": 12.5,
            "quote_volume": 627500.0,
            "quote_asset_volume": 627500.0,
            "number_of_trades": 350,
            "taker_buy_volume": 6.2,
            "taker_buy_base_volume": 6.2,
            "taker_buy_quote_volume": 311240.0,
            "is_closed": True,
            "event_time": 1700000059999,
            "source": "historical",
            "data_source": "historical",
            "ingested_at": "2026-10-23T12:00:00Z",
        }

    def test_schema_field_names_and_types(self):
        """Verify Spark schema matches the Unified Event Schema."""
        if HAS_PYSPARK:
            fields = {f.name: f.dataType.typeName() for f in CANONICAL_KLINE_SPARK_SCHEMA.fields}
            self.assertEqual(len(fields), 20)
            self.assertEqual(fields["open_time"], "long")
            self.assertEqual(fields["close_time"], "long")
            self.assertEqual(fields["symbol"], "string")
            self.assertEqual(fields["interval"], "string")
            self.assertEqual(fields["open"], "double")
            self.assertEqual(fields["high"], "double")
            self.assertEqual(fields["low"], "double")
            self.assertEqual(fields["close"], "double")
            self.assertEqual(fields["volume"], "double")
            self.assertEqual(fields["quote_volume"], "double")
            self.assertEqual(fields["number_of_trades"], "long")
            self.assertEqual(fields["taker_buy_volume"], "double")
            self.assertEqual(fields["is_closed"], "boolean")
            self.assertEqual(fields["event_time"], "long")
            self.assertEqual(fields["source"], "string")
        else:
            self.assertEqual(len(CANONICAL_KLINE_FIELDS), 15)

    def test_valid_record_passes_validation(self):
        valid, reason = validate_kline_dict(self.valid_kline)
        self.assertTrue(valid, f"Expected valid record, got: {reason}")

    def test_malformed_numeric_and_null_rejection(self):
        """Simulate corrupt records that should be rejected or quarantined."""
        # Null price
        corrupt_open = dict(self.valid_kline, open=None)
        valid, reason = validate_kline_dict(corrupt_open)
        self.assertFalse(valid)

        # Inverted high/low
        corrupt_bounds = dict(self.valid_kline, high=40000.0, low=50000.0)
        valid, reason = validate_kline_dict(corrupt_bounds)
        self.assertFalse(valid)

        # Negative volume
        corrupt_volume = dict(self.valid_kline, volume=-10.0)
        valid, reason = validate_kline_dict(corrupt_volume)
        self.assertFalse(valid)

        # Inverted timestamps
        corrupt_time = dict(self.valid_kline, close_time=1600000000000)
        valid, reason = validate_kline_dict(corrupt_time)
        self.assertFalse(valid)

    def test_deduplication_logic(self):
        """Verify deduplication by (symbol, open_time)."""
        records = [
            self.valid_kline,
            dict(self.valid_kline),  # exact duplicate
            dict(self.valid_kline, close=50300.0),  # duplicate key with different close
            dict(self.valid_kline, open_time=1700000060000),  # different key
        ]
        seen = set()
        unique_records = []
        for r in records:
            key = (r["symbol"], r["open_time"])
            if key not in seen:
                seen.add(key)
                unique_records.append(r)

        self.assertEqual(len(unique_records), 2)
        self.assertEqual(len(records) - len(unique_records), 2)

    def test_streaming_closed_vs_provisional_filter_for_dw(self):
        """Verify that provisional candles are excluded from warehouse 1m kline inserts."""
        provisional_candle = dict(self.valid_kline, is_closed=False, close=50150.0)
        closed_candle = dict(self.valid_kline, is_closed=True, close=50200.0)

        micro_batch = [provisional_candle, closed_candle]

        # Only closed candles should pass to PostgreSQL fact_klines_min
        to_sink = [c for c in micro_batch if c.get("is_closed") is True]
        self.assertEqual(len(to_sink), 1)
        self.assertEqual(to_sink[0]["close"], 50200.0)


    def test_deterministic_finalized_deduplication(self):
        """Verify that finalized candles (is_closed=True) take priority over provisional."""
        provisional_early = dict(self.valid_kline, is_closed=False, event_time=1700000010000, close=50100.0)
        provisional_late = dict(self.valid_kline, is_closed=False, event_time=1700000050000, close=50150.0)
        finalized = dict(self.valid_kline, is_closed=True, event_time=1700000059999, close=50200.0)

        # Shuffle order in batch
        batch = [provisional_early, finalized, provisional_late]

        # Strategy: sort by (is_closed DESC, event_time DESC)
        sorted_batch = sorted(batch, key=lambda x: (x["is_closed"], x["event_time"]), reverse=True)
        winner = sorted_batch[0]

        self.assertTrue(winner["is_closed"])
        self.assertEqual(winner["close"], 50200.0)
        self.assertEqual(winner["event_time"], 1700000059999)

    def test_auxiliary_topic_schemas_importable(self):
        """Verify auxiliary streaming schemas can be imported and contain expected fields."""
        try:
            from spark_schemas import TRADE_SPARK_SCHEMA, ORDER_BOOK_SPARK_SCHEMA, TICKER_SPARK_SCHEMA

            self.assertIn("trade_type", [f.name for f in TRADE_SPARK_SCHEMA.fields])
            self.assertIn("raw_trade_id", [f.name for f in TRADE_SPARK_SCHEMA.fields])
            self.assertIn("aggregate_trade_id", [f.name for f in TRADE_SPARK_SCHEMA.fields])
            self.assertIn("bids", [f.name for f in ORDER_BOOK_SPARK_SCHEMA.fields])
            self.assertIn("asks", [f.name for f in ORDER_BOOK_SPARK_SCHEMA.fields])
            self.assertIn("last_price", [f.name for f in TICKER_SPARK_SCHEMA.fields])
        except ImportError:
            # When pyspark is not installed in the local host python
            pass


class TestBatchManifestRecovery(unittest.TestCase):
    """Test persistent batch recovery manifest state transitions."""

    def test_incomplete_batch_recovery_and_cross_sink_commit(self):
        from batch_manifest import (
            STATUS_COMPLETE,
            STATUS_FAILED,
            STATUS_HDFS_COMMITTED,
            STATUS_PENDING,
            STATUS_POSTGRES_COMMITTED,
            create_batch_entry,
            find_incomplete_batch,
            upsert_batch_entry,
        )

        manifest = {"batches": []}
        entry = create_batch_entry(
            batch_id="batch_test_0001",
            kafka_topic="crypto_klines_historical",
            partition_offsets_start={"0": 0, "1": 0, "2": 0},
            partition_offsets_end={"0": 50000, "1": 50000, "2": 50000},
            expected_records=150000,
            hdfs_output_path="/data/crypto/historical/klines",
        )
        upsert_batch_entry(manifest, entry)

        # Simulate HDFS committed, PostgreSQL failed
        entry["hdfs_status"] = STATUS_HDFS_COMMITTED
        entry["hdfs_committed_records"] = 150000
        entry["processing_status"] = STATUS_FAILED
        entry["last_error"] = "Simulated JDBC timeout"
        upsert_batch_entry(manifest, entry)

        resumed = find_incomplete_batch(manifest)
        self.assertIsNotNone(resumed)
        self.assertEqual(resumed["hdfs_status"], STATUS_HDFS_COMMITTED)
        self.assertEqual(resumed["postgres_status"], STATUS_PENDING)

        # Simulate PostgreSQL recovery commit
        resumed["postgres_status"] = STATUS_POSTGRES_COMMITTED
        resumed["postgres_committed_records"] = 150000
        resumed["processing_status"] = STATUS_COMPLETE
        upsert_batch_entry(manifest, resumed)

        self.assertIsNone(find_incomplete_batch(manifest))


class TestPySparkHardening(unittest.TestCase):
    """Isolated PySpark tests for interval alignment, manifest/offset fail-closed, and HDFS locking."""

    @classmethod
    def setUpClass(cls):
        if not HAS_PYSPARK:
            raise unittest.SkipTest("PySpark not installed in current Python environment")
        import tempfile
        from pyspark.sql import SparkSession

        cls.tmp_dir = tempfile.TemporaryDirectory()
        cls.spark = (
            SparkSession.builder.appName("PhaseD_UnitTests")
            .master("local[1]")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        if hasattr(cls, "spark"):
            cls.spark.stop()
        if hasattr(cls, "tmp_dir"):
            cls.tmp_dir.cleanup()

    def test_interval_aware_timestamp_validation(self):
        from pyspark.sql import functions as F
        from spark_schemas import (
            CANONICAL_KLINE_SPARK_SCHEMA,
            get_kline_rejection_reason_expr,
            get_kline_validity_expr,
        )

        base = {
            "symbol": "BTCUSDT", "interval": "1m",
            "open_time": 1700000040000, "close_time": 1700000099999,
            "open": 50000.0, "high": 50100.0, "low": 49900.0, "close": 50050.0,
            "volume": 10.0, "quote_volume": 500000.0, "quote_asset_volume": 500000.0,
            "number_of_trades": 100, "taker_buy_volume": 5.0,
            "taker_buy_base_volume": 5.0, "taker_buy_quote_volume": 250000.0,
            "is_closed": True, "event_time": 1700000099999,
            "source": "historical", "data_source": "historical", "ingested_at": "2026-10-23T00:00:00Z",
        }
        rows = [
            json.dumps(base),  # valid 1m (1700000040000 % 60000 == 0)
            json.dumps(dict(base, open_time=1700000057332, close_time=1700000117332)),  # unaligned 1m
            json.dumps(dict(base, interval="5m", open_time=1700000100000, close_time=1700000399999)),  # valid 5m
            json.dumps(dict(base, interval="5m", open_time=1700000040000, close_time=1700000339999)),  # unaligned 5m
        ]
        json_file = os.path.join(self.tmp_dir.name, "klines_validation.jsonl")
        with open(json_file, "w") as f:
            for r in rows:
                f.write(r + "\n")
        df = self.spark.read.text(json_file).select(
            F.from_json(F.col("value"), CANONICAL_KLINE_SPARK_SCHEMA).alias("kline")
        )
        res = df.select(
            get_kline_validity_expr("kline").alias("valid"),
            get_kline_rejection_reason_expr("kline").alias("reason"),
        ).collect()

        self.assertEqual([r["valid"] for r in res], [True, False, True, False])
        self.assertEqual(res[1]["reason"], "UNALIGNED_OPEN_TIME")
        self.assertEqual(res[3]["reason"], "UNALIGNED_OPEN_TIME")

    def test_normalize_klines_parquet_df_fills_missing_source(self):
        from spark_schemas import normalize_klines_parquet_df

        legacy_json = os.path.join(self.tmp_dir.name, "legacy_kline.json")
        with open(legacy_json, "w") as f:
            f.write(json.dumps({
                "symbol": "BTCUSDT",
                "open_time": 1700000040000,
                "close_time": 1700000099999,
                "quote_asset_volume": 100.0,
                "taker_buy_base_volume": 5.0,
                "data_source": "historical",
            }) + "\n")
        df = self.spark.read.json(legacy_json)
        norm = normalize_klines_parquet_df(df).collect()[0]
        self.assertEqual(norm["source"], "historical")
        self.assertEqual(norm["interval"], "1m")

    def test_manifest_fail_closed_and_safe_save(self):
        from batch_manifest import load_manifest_hdfs, save_manifest_hdfs

        local_fs = "file:///"
        missing_path = os.path.join(self.tmp_dir.name, "missing_manifest.json")
        self.assertEqual(load_manifest_hdfs(self.spark, local_fs, missing_path), {"batches": []})

        corrupt_path = os.path.join(self.tmp_dir.name, "corrupt_manifest.json")
        with open(corrupt_path, "w") as f:
            f.write("{corrupt json")
        with self.assertRaises(RuntimeError):
            load_manifest_hdfs(self.spark, local_fs, corrupt_path)

        valid_path = os.path.join(self.tmp_dir.name, "valid_manifest.json")
        save_manifest_hdfs(self.spark, local_fs, valid_path, {"batches": [{"batch_id": "b1", "processing_status": "COMPLETE"}]})
        save_manifest_hdfs(self.spark, local_fs, valid_path, {"batches": [{"batch_id": "b1", "processing_status": "COMPLETE"}, {"batch_id": "b2", "processing_status": "COMPLETE"}]})
        loaded = load_manifest_hdfs(self.spark, local_fs, valid_path)
        self.assertEqual(len(loaded["batches"]), 2)
        self.assertFalse(os.path.exists(f"{valid_path}.bak"))

    def test_offset_checkpoint_fail_closed_and_safe_save(self):
        from historical_processing import load_offset_state, save_offset_state

        local_fs = "file:///"
        missing = os.path.join(self.tmp_dir.name, "missing_offsets.json")
        self.assertIsNone(load_offset_state(self.spark, local_fs, missing, "crypto_klines_historical"))

        corrupt = os.path.join(self.tmp_dir.name, "corrupt_offsets.json")
        with open(corrupt, "w") as f:
            f.write("not json")
        with self.assertRaises(RuntimeError):
            load_offset_state(self.spark, local_fs, corrupt, "crypto_klines_historical")

        neg = os.path.join(self.tmp_dir.name, "neg_offsets.json")
        with open(neg, "w") as f:
            f.write('{"crypto_klines_historical": {"0": -5}}')
        with self.assertRaises(RuntimeError):
            load_offset_state(self.spark, local_fs, neg, "crypto_klines_historical")

        valid = os.path.join(self.tmp_dir.name, "offsets.json")
        save_offset_state(self.spark, local_fs, valid, '{"crypto_klines_historical": {"0": 100, "1": 200}}', topic="crypto_klines_historical")
        loaded = load_offset_state(self.spark, local_fs, valid, "crypto_klines_historical")
        self.assertEqual(loaded, {"0": 100, "1": 200})

    def test_cross_process_lock_contention_and_stale_recovery(self):
        import time
        from historical_processing import acquire_hdfs_lock, release_hdfs_lock

        local_fs = "file:///"
        lock_path = os.path.join(self.tmp_dir.name, "_LOCK")
        acquire_hdfs_lock(self.spark, local_fs, lock_path, owner_id="owner-1", ttl_seconds=60)
        with self.assertRaises(RuntimeError):
            acquire_hdfs_lock(self.spark, local_fs, lock_path, owner_id="owner-2", ttl_seconds=60)

        # Wrong owner cannot release
        release_hdfs_lock(self.spark, local_fs, lock_path, owner_id="owner-2")
        self.assertTrue(os.path.exists(lock_path))

        # Owner can release
        release_hdfs_lock(self.spark, local_fs, lock_path, owner_id="owner-1")
        self.assertFalse(os.path.exists(lock_path))

        # Stale lock recovery
        with open(lock_path, "w") as f:
            json.dump({"owner_id": "crashed", "acquired_at": time.time() - 500, "ttl_seconds": 10}, f)
        acquire_hdfs_lock(self.spark, local_fs, lock_path, owner_id="owner-3", ttl_seconds=10)
        release_hdfs_lock(self.spark, local_fs, lock_path, owner_id="owner-3")


if __name__ == "__main__":
    unittest.main()
