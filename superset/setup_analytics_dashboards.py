"""
superset/setup_analytics_dashboards.py
Idempotently registers all validated PostgreSQL analytics views (`vw_analytics_*`)
in Apache Superset and creates the 4 published analytical dashboards while preserving
existing dashboards.
"""

import json
import uuid


def _build_position_json(dash_title: str, slice_objs: list) -> str:
    """Build a valid Superset Grid v2 position_json layout for a list of Slices."""
    grid_children = []
    pos = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
        "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
        "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": dash_title}},
    }

    for idx in range(0, len(slice_objs), 2):
        row_id = f"ROW-{uuid.uuid4().hex[:8]}"
        row_children = []
        pair = slice_objs[idx : idx + 2]
        col_width = 12 if len(pair) == 1 else 6
        for sl in pair:
            chart_id = f"CHART-{uuid.uuid4().hex[:8]}"
            pos[chart_id] = {
                "type": "CHART",
                "id": chart_id,
                "children": [],
                "parents": ["ROOT_ID", "GRID_ID", row_id],
                "meta": {
                    "width": col_width,
                    "height": 50,
                    "chartId": sl.id,
                    "sliceName": sl.slice_name,
                },
            }
            row_children.append(chart_id)
        pos[row_id] = {
            "type": "ROW",
            "id": row_id,
            "children": row_children,
            "parents": ["ROOT_ID", "GRID_ID"],
            "meta": {"background": "BACKGROUND_TRANSPARENT"},
        }
        grid_children.append(row_id)

    pos["GRID_ID"]["children"] = grid_children
    return json.dumps(pos)


def setup_superset():
    from superset.app import create_app

    app = create_app()
    with app.app_context():
        from superset.connectors.sqla.models import SqlaTable, SqlMetric
        from superset.extensions import db
        from superset.models.core import Database
        from superset.models.dashboard import Dashboard
        from superset.models.slice import Slice

        dw = db.session.query(Database).filter_by(database_name="Crypto Data Warehouse").first()
        if not dw:
            raise RuntimeError("Database 'Crypto Data Warehouse' not found in Superset.")

        dataset_specs = [
            ("vw_analytics_market_overview", "latest_open_time", "Latest per-symbol prices, 1h/24h returns, and 24h volume/trades."),
            ("vw_analytics_klines_hourly", "hour_time", "Hourly OHLCV, returns, and intra-hour range volatility (last 30 days)."),
            ("vw_analytics_klines_daily", "kline_date", "Daily OHLCV and daily return % derived from fact_klines_min."),
            ("vw_analytics_trades_1m", "minute_time", "1-minute bucketed trade counts, taker buy/sell volume, and avg trade size."),
            ("vw_analytics_order_book", "event_time", "Top-of-book bid/ask spread (bps/%), mid price, depth, and order book imbalance."),
            ("vw_analytics_streaming_health", "latest_event_time", "Per-table and per-symbol streaming freshness lag and row counts."),
            ("vw_analytics_ml_predictions", "open_time", "Live ML predictions from fact_predictions (model, horizon, direction, confidence)."),
            ("vw_analytics_ml_outcomes", "open_time", "Outcome tracking joining fact_predictions with future 1m klines once elapsed."),
            ("vw_analytics_ml_model_performance", None, "Offline Phase 3G.3 multi-model/multi-symbol evaluation & backtest metrics."),
        ]

        datasets = {}
        for tbl_name, dttm_col, desc in dataset_specs:
            ds = db.session.query(SqlaTable).filter_by(database_id=dw.id, table_name=tbl_name).first()
            if not ds:
                ds = SqlaTable(table_name=tbl_name, database=dw, schema="public", description=desc)
                db.session.add(ds)
                db.session.flush()
            else:
                ds.description = desc
            ds.fetch_metadata()
            if dttm_col:
                ds.main_dttm_col = dttm_col
            if not any(m.metric_name == "row_count" for m in ds.metrics):
                ds.metrics.append(SqlMetric(metric_name="row_count", expression="COUNT(*)", metric_type="count"))
            datasets[tbl_name] = ds

        db.session.commit()

        def upsert_chart(slice_name: str, viz_type: str, ds_name: str, params_dict: dict) -> Slice:
            ds = datasets[ds_name]
            params_dict = dict(params_dict)
            params_dict["datasource"] = f"{ds.id}__table"
            params_dict["viz_type"] = viz_type
            sl = db.session.query(Slice).filter_by(slice_name=slice_name).first()
            if not sl:
                sl = Slice(
                    slice_name=slice_name,
                    viz_type=viz_type,
                    datasource_type="table",
                    datasource_id=ds.id,
                    params=json.dumps(params_dict),
                )
                db.session.add(sl)
            else:
                sl.viz_type = viz_type
                sl.datasource_id = ds.id
                sl.params = json.dumps(params_dict)
            db.session.flush()
            return sl

        def upsert_dashboard(title: str, slug: str, chart_list: list) -> Dashboard:
            dash = db.session.query(Dashboard).filter_by(dashboard_title=title).first()
            if not dash:
                dash = Dashboard(dashboard_title=title, slug=slug, published=True)
                db.session.add(dash)
                db.session.flush()
            else:
                dash.slug = slug
                dash.published = True
            dash.slices = chart_list
            dash.position_json = _build_position_json(title, chart_list)
            dash.json_metadata = json.dumps({"refresh_frequency": 60, "timed_refresh_immune_slices": []})
            db.session.flush()
            return dash

        # Dashboard 1: Crypto Market Overview
        d1_charts = [
            upsert_chart(
                "Market Overview — Latest Prices & 24h Activity",
                "table",
                "vw_analytics_market_overview",
                {
                    "query_mode": "raw",
                    "all_columns": ["symbol", "latest_price", "pct_change_1h", "pct_change_24h", "volume_24h", "trades_24h", "latest_open_time"],
                    "order_by_cols": [["trades_24h", False]],
                    "row_limit": 50,
                },
            ),
            upsert_chart(
                "Hourly Close Price Trends (30d)",
                "echarts_timeseries_line",
                "vw_analytics_klines_hourly",
                {
                    "x_axis": "hour_time",
                    "time_grain_sqla": "PT1H",
                    "metrics": [{"expressionType": "SQL", "sqlExpression": "AVG(close_price)", "label": "Close Price"}],
                    "groupby": ["symbol"],
                    "row_limit": 5000,
                },
            ),
            upsert_chart(
                "Hourly Quote Volume Trends (30d)",
                "echarts_timeseries_bar",
                "vw_analytics_klines_hourly",
                {
                    "x_axis": "hour_time",
                    "time_grain_sqla": "PT1H",
                    "metrics": [{"expressionType": "SQL", "sqlExpression": "SUM(total_quote_volume)", "label": "Quote Volume (USDT)"}],
                    "groupby": ["symbol"],
                    "row_limit": 5000,
                },
            ),
            upsert_chart(
                "Hourly Intra-Hour Range Volatility (%)",
                "echarts_timeseries_line",
                "vw_analytics_klines_hourly",
                {
                    "x_axis": "hour_time",
                    "time_grain_sqla": "PT1H",
                    "metrics": [{"expressionType": "SQL", "sqlExpression": "AVG(hourly_range_volatility_pct)", "label": "Range Volatility %"}],
                    "groupby": ["symbol"],
                    "row_limit": 5000,
                },
            ),
        ]
        d1 = upsert_dashboard("Crypto Market Overview", "crypto-market-overview", d1_charts)

        # Dashboard 2: Market Microstructure
        d2_charts = [
            upsert_chart(
                "1m Trade Volume Over Time",
                "echarts_timeseries_bar",
                "vw_analytics_trades_1m",
                {
                    "x_axis": "minute_time",
                    "time_grain_sqla": "PT1M",
                    "metrics": [{"expressionType": "SQL", "sqlExpression": "SUM(total_quote_volume)", "label": "Trade Quote Volume"}],
                    "groupby": ["symbol"],
                    "row_limit": 5000,
                },
            ),
            upsert_chart(
                "Taker Buy vs Sell Volume & Avg Trade Size",
                "table",
                "vw_analytics_trades_1m",
                {
                    "query_mode": "aggregate",
                    "groupby": ["symbol"],
                    "metrics": [
                        {"expressionType": "SQL", "sqlExpression": "SUM(trade_count)", "label": "Total Trades"},
                        {"expressionType": "SQL", "sqlExpression": "SUM(taker_buy_volume)", "label": "Taker Buy Vol"},
                        {"expressionType": "SQL", "sqlExpression": "SUM(taker_sell_volume)", "label": "Taker Sell Vol"},
                        {"expressionType": "SQL", "sqlExpression": "AVG(avg_trade_size)", "label": "Avg Trade Size"},
                    ],
                    "row_limit": 50,
                },
            ),
            upsert_chart(
                "Top-of-Book Bid/Ask Spread (bps)",
                "echarts_timeseries_line",
                "vw_analytics_order_book",
                {
                    "x_axis": "event_time",
                    "time_grain_sqla": "PT1M",
                    "metrics": [{"expressionType": "SQL", "sqlExpression": "AVG(spread_bps)", "label": "Avg Spread (bps)"}],
                    "groupby": ["symbol"],
                    "row_limit": 5000,
                },
            ),
            upsert_chart(
                "Order Book Imbalance (-1 to +1)",
                "echarts_timeseries_line",
                "vw_analytics_order_book",
                {
                    "x_axis": "event_time",
                    "time_grain_sqla": "PT1M",
                    "metrics": [{"expressionType": "SQL", "sqlExpression": "AVG(order_book_imbalance)", "label": "Avg Imbalance"}],
                    "groupby": ["symbol"],
                    "row_limit": 5000,
                },
            ),
        ]
        d2 = upsert_dashboard("Market Microstructure", "market-microstructure", d2_charts)

        # Dashboard 3: ML Predictions & Performance
        d3_charts = [
            upsert_chart(
                "Offline Model Evaluation (Phase 3G.3 — 5m Horizon)",
                "table",
                "vw_analytics_ml_model_performance",
                {
                    "query_mode": "raw",
                    "all_columns": [
                        "model_name", "symbol", "eval_samples", "val_auc", "test_auc",
                        "test_accuracy", "majority_baseline_accuracy", "f1_score", "brier_score",
                        "backtest_net_win_rate", "backtest_mean_net_bps", "evaluation_scope",
                    ],
                    "row_limit": 50,
                },
            ),
            upsert_chart(
                "Live Predictions Summary (fact_predictions)",
                "table",
                "vw_analytics_ml_predictions",
                {
                    "query_mode": "aggregate",
                    "groupby": ["model_version", "symbol", "predicted_direction"],
                    "metrics": [
                        {"expressionType": "SQL", "sqlExpression": "COUNT(*)", "label": "Prediction Count"},
                        {"expressionType": "SQL", "sqlExpression": "AVG(prediction_probability)", "label": "Avg Confidence"},
                    ],
                    "row_limit": 100,
                },
            ),
            upsert_chart(
                "Live Prediction History",
                "table",
                "vw_analytics_ml_predictions",
                {
                    "query_mode": "raw",
                    "all_columns": ["open_time", "symbol", "current_close", "predicted_direction", "prediction_probability", "model_version"],
                    "order_by_cols": [["open_time", False]],
                    "row_limit": 200,
                },
            ),
            upsert_chart(
                "Prediction Outcomes (Resolved vs Pending)",
                "table",
                "vw_analytics_ml_outcomes",
                {
                    "query_mode": "raw",
                    "all_columns": [
                        "open_time", "symbol", "horizon_min", "predicted_direction",
                        "actual_direction", "is_correct", "outcome_status", "realized_return_bps", "model_version",
                    ],
                    "order_by_cols": [["open_time", False]],
                    "row_limit": 200,
                },
            ),
        ]
        d3 = upsert_dashboard("ML Predictions & Performance", "ml-predictions-performance", d3_charts)

        # Dashboard 4: Pipeline Health
        d4_charts = [
            upsert_chart(
                "Streaming Freshness & Lag (Seconds)",
                "table",
                "vw_analytics_streaming_health",
                {
                    "query_mode": "aggregate",
                    "groupby": ["stream_name"],
                    "metrics": [
                        {"expressionType": "SQL", "sqlExpression": "COUNT(DISTINCT symbol)", "label": "Active Symbols"},
                        {"expressionType": "SQL", "sqlExpression": "SUM(total_rows)", "label": "Total Rows"},
                        {"expressionType": "SQL", "sqlExpression": "MAX(latest_event_time)", "label": "Latest Event UTC"},
                        {"expressionType": "SQL", "sqlExpression": "MIN(freshness_lag_seconds)", "label": "Min Lag (s)"},
                        {"expressionType": "SQL", "sqlExpression": "MAX(freshness_lag_seconds)", "label": "Max Lag (s)"},
                    ],
                    "row_limit": 20,
                },
            ),
            upsert_chart(
                "Per-Symbol Streaming Freshness Detail",
                "table",
                "vw_analytics_streaming_health",
                {
                    "query_mode": "raw",
                    "all_columns": ["stream_name", "symbol", "total_rows", "latest_event_time", "freshness_lag_seconds"],
                    "order_by_cols": [["freshness_lag_seconds", False]],
                    "row_limit": 100,
                },
            ),
            upsert_chart(
                "Daily Candle Ingestion Completeness",
                "echarts_timeseries_bar",
                "vw_analytics_klines_daily",
                {
                    "x_axis": "kline_date",
                    "time_grain_sqla": "P1D",
                    "metrics": [{"expressionType": "SQL", "sqlExpression": "SUM(minute_bars)", "label": "1m Bars Ingested"}],
                    "row_limit": 500,
                },
            ),
        ]
        d4 = upsert_dashboard("Pipeline Health", "pipeline-health", d4_charts)

        db.session.commit()
        print("SUPERSET_SETUP_OK:")
        for d in (d1, d2, d3, d4):
            print(f"  Dashboard id={d.id} title='{d.dashboard_title}' slug='{d.slug}' charts={len(d.slices)} published={d.published}")


if __name__ == "__main__":
    setup_superset()
