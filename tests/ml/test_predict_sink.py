"""
==============================================================================
tests/ml/test_predict_sink.py
Tests for PostgreSQL fact_predictions mapping, validation, opt-in safety,
idempotency, and transaction rollback behavior.
==============================================================================
"""

from datetime import datetime
from decimal import Decimal
import os
import sys
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from spark.apps.ml.predict_sink import (
    format_model_version,
    map_predictions_for_dw,
    publish_predictions,
)


def _sample_predictions_df() -> pd.DataFrame:
    return pd.DataFrame([
        {
            "symbol": "btcusdt",
            "open_time": 1700000040000,
            "open_time_dt": pd.Timestamp("2023-11-14 22:14:00"),
            "horizon_min": 5,
            "model_name": "logreg",
            "label": 1,
            "prediction": 1,
            "p_up": 0.62345,
            "current_close": 50123.456789,
            "future_return": 0.002,
        },
        {
            "symbol": "ETHUSDT",
            "open_time": 1700000100000,
            "open_time_dt": pd.Timestamp("2023-11-14 22:15:00"),
            "horizon_min": 15,
            "model_name": "rf",
            "label": 0,
            "prediction": 0,
            "p_up": 0.3125,
            "current_close": 2400.5,
            "future_return": -0.001,
        },
    ])


class TestPredictSinkMapping:
    def test_schema_direction_timestamp_and_probability_mapping(self) -> None:
        rows = map_predictions_for_dw(_sample_predictions_df(), version_tag="v1")
        assert len(rows) == 2

        r0 = rows[0]
        assert r0[0] == datetime(2023, 11, 14, 22, 14, 0)
        assert r0[1] == "BTCUSDT"
        assert r0[2] == Decimal("50123.45678900")
        assert r0[3] == "UP"
        assert r0[4] == Decimal("0.6235")
        assert r0[5] == "logreg_5m_v1"

        r1 = rows[1]
        assert r1[0] == datetime(2023, 11, 14, 22, 15, 0)
        assert r1[1] == "ETHUSDT"
        assert r1[3] == "DOWN"
        # DOWN probability = 1 - 0.3125 = 0.6875
        assert r1[4] == Decimal("0.6875")
        assert r1[5] == "rf_15m_v1"

    def test_model_version_formatting_and_length_guard(self) -> None:
        assert format_model_version("GBT", 60) == "gbt_60m"
        assert format_model_version("logreg", 5, "v2") == "logreg_5m_v2"
        with pytest.raises(ValueError, match="VARCHAR\\(32\\)"):
            format_model_version("logreg", 60, "this_version_tag_is_far_too_long_for_db")

    def test_invalid_inputs_fail_closed(self) -> None:
        df_bad_pred = _sample_predictions_df()
        df_bad_pred.loc[0, "prediction"] = 2
        with pytest.raises(ValueError, match="must be 0 or 1"):
            map_predictions_for_dw(df_bad_pred)

        df_bad_prob = _sample_predictions_df()
        df_bad_prob.loc[0, "p_up"] = 1.25
        with pytest.raises(ValueError, match="p_up"):
            map_predictions_for_dw(df_bad_prob)

        df_bad_close = _sample_predictions_df()
        df_bad_close.loc[1, "current_close"] = -10.0
        with pytest.raises(ValueError, match="current_close"):
            map_predictions_for_dw(df_bad_close)

        df_missing = _sample_predictions_df().drop(columns=["p_up"])
        with pytest.raises(ValueError, match="missing required columns"):
            map_predictions_for_dw(df_missing)

    def test_in_batch_duplicates_and_conflicts(self) -> None:
        df = _sample_predictions_df()
        df_exact_dup = pd.concat([df, df.iloc[[0]]], ignore_index=True)
        rows = map_predictions_for_dw(df_exact_dup)
        assert len(rows) == 2

        df_conflict = pd.concat([df, df.iloc[[0]].assign(prediction=0)], ignore_index=True)
        with pytest.raises(ValueError, match="Conflicting duplicate"):
            map_predictions_for_dw(df_conflict)

    def test_dry_run_default_never_writes_to_postgres(self) -> None:
        with patch.dict("sys.modules", {"psycopg2": MagicMock()}) as _:
            res = publish_predictions(_sample_predictions_df(), publish=False)
            assert res == {
                "published": False,
                "validated_rows": 2,
                "inserted_rows": 0,
                "skipped_existing_rows": 0,
            }

    def test_transaction_commit_and_rollback_on_failure(self) -> None:
        mock_cur = MagicMock()
        mock_cur.rowcount = 2
        mock_conn = MagicMock()
        mock_conn.cursor.return_value.__enter__.return_value = mock_cur

        mock_psycopg2 = MagicMock()
        mock_psycopg2.connect.return_value = mock_conn
        mock_extras = MagicMock()

        with patch.dict("sys.modules", {"psycopg2": mock_psycopg2, "psycopg2.extras": mock_extras}):
            res = publish_predictions(_sample_predictions_df(), pg_config={"host": "fake"}, publish=True)
            assert res["published"] is True
            assert res["inserted_rows"] == 2
            assert res["skipped_existing_rows"] == 0
            mock_conn.commit.assert_called_once()
            mock_conn.rollback.assert_not_called()

        # Simulate SQL failure mid-transaction -> rollback must execute
        mock_conn2 = MagicMock()
        mock_cur2 = MagicMock()
        mock_cur2.execute.side_effect = [None, None, RuntimeError("simulated DB failure")]
        mock_conn2.cursor.return_value.__enter__.return_value = mock_cur2
        mock_psycopg2.connect.return_value = mock_conn2

        with patch.dict("sys.modules", {"psycopg2": mock_psycopg2, "psycopg2.extras": mock_extras}):
            with pytest.raises(RuntimeError, match="simulated DB failure"):
                publish_predictions(_sample_predictions_df(), pg_config={"host": "fake"}, publish=True)
            mock_conn2.rollback.assert_called_once()
            mock_conn2.commit.assert_not_called()
