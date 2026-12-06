-- ==============================================================================
-- postgres-dw/analytics_views.sql
-- Phase 5 & Phase 6: Analytical & Outcome Tracking Views for Apache Superset
-- Additive, idempotent (CREATE OR REPLACE VIEW). Does not modify base tables.
-- ==============================================================================

-- A. Market Overview (Indexed LATERAL per symbol — sub-second on 10M rows)
CREATE OR REPLACE VIEW vw_analytics_market_overview AS
WITH latest_per_symbol AS (
    SELECT
        d.symbol,
        d.base_asset,
        d.quote_asset,
        l.open_time AS latest_open_time,
        l.close AS latest_price,
        l.open AS latest_open,
        l.high AS latest_high,
        l.low AS latest_low,
        l.volume AS latest_volume_1m,
        l.number_of_trades AS latest_trades_1m
    FROM dim_symbol d
    CROSS JOIN LATERAL (
        SELECT k.open_time, k.open, k.high, k.low, k.close, k.volume, k.number_of_trades
        FROM fact_klines_min k
        WHERE k.symbol = d.symbol
        ORDER BY k.open_time DESC
        LIMIT 1
    ) l
),
stats_24h AS (
    SELECT
        l.symbol,
        s.volume_24h,
        s.quote_volume_24h,
        s.trades_24h,
        s.high_24h,
        s.low_24h
    FROM latest_per_symbol l
    CROSS JOIN LATERAL (
        SELECT
            SUM(k.volume) AS volume_24h,
            SUM(k.quote_volume) AS quote_volume_24h,
            SUM(k.number_of_trades) AS trades_24h,
            MAX(k.high) AS high_24h,
            MIN(k.low) AS low_24h
        FROM fact_klines_min k
        WHERE k.symbol = l.symbol
          AND k.open_time > l.latest_open_time - INTERVAL '24 hours'
          AND k.open_time <= l.latest_open_time
    ) s
),
price_1h_ago AS (
    SELECT l.symbol, p1.close AS price_1h_ago
    FROM latest_per_symbol l
    CROSS JOIN LATERAL (
        SELECT k.close
        FROM fact_klines_min k
        WHERE k.symbol = l.symbol
          AND k.open_time <= l.latest_open_time - INTERVAL '1 hour'
          AND k.open_time >= l.latest_open_time - INTERVAL '2 hours'
        ORDER BY k.open_time DESC
        LIMIT 1
    ) p1
),
price_24h_ago AS (
    SELECT l.symbol, p24.close AS price_24h_ago
    FROM latest_per_symbol l
    CROSS JOIN LATERAL (
        SELECT k.close
        FROM fact_klines_min k
        WHERE k.symbol = l.symbol
          AND k.open_time <= l.latest_open_time - INTERVAL '24 hours'
          AND k.open_time >= l.latest_open_time - INTERVAL '25 hours'
        ORDER BY k.open_time DESC
        LIMIT 1
    ) p24
)
SELECT
    l.symbol,
    l.base_asset,
    l.quote_asset,
    l.latest_open_time,
    l.latest_price,
    p1.price_1h_ago,
    ROUND(((l.latest_price - p1.price_1h_ago) / NULLIF(p1.price_1h_ago, 0) * 100)::numeric, 4) AS pct_change_1h,
    p24.price_24h_ago,
    ROUND(((l.latest_price - p24.price_24h_ago) / NULLIF(p24.price_24h_ago, 0) * 100)::numeric, 4) AS pct_change_24h,
    s.high_24h,
    s.low_24h,
    s.volume_24h,
    s.quote_volume_24h,
    s.trades_24h,
    l.latest_volume_1m,
    l.latest_trades_1m
FROM latest_per_symbol l
LEFT JOIN stats_24h s ON l.symbol = s.symbol
LEFT JOIN price_1h_ago p1 ON l.symbol = p1.symbol
LEFT JOIN price_24h_ago p24 ON l.symbol = p24.symbol;

-- B1. Historical Market Analytics (Hourly OHLCV + Returns + Intra-hour Volatility, derived from fact_klines_min)
CREATE OR REPLACE VIEW vw_analytics_klines_hourly AS
WITH hourly_base AS (
    SELECT
        date_trunc('hour', open_time) AS hour_time,
        symbol,
        (ARRAY_AGG(open ORDER BY open_time ASC))[1] AS open_price,
        MAX(high) AS high_price,
        MIN(low) AS low_price,
        (ARRAY_AGG(close ORDER BY open_time DESC))[1] AS close_price,
        SUM(volume) AS total_volume,
        SUM(quote_volume) AS total_quote_volume,
        SUM(number_of_trades) AS total_trades,
        COUNT(*) AS candle_count
    FROM fact_klines_min
    WHERE open_time >= (SELECT MAX(open_time) - INTERVAL '30 days' FROM fact_klines_min)
    GROUP BY 1, 2
)
SELECT
    hour_time,
    symbol,
    open_price,
    high_price,
    low_price,
    close_price,
    total_volume,
    total_quote_volume,
    total_trades,
    candle_count,
    ROUND(((close_price - open_price) / NULLIF(open_price, 0) * 100)::numeric, 4) AS hourly_return_pct,
    ROUND(((high_price - low_price) / NULLIF(open_price, 0) * 100)::numeric, 4) AS hourly_range_volatility_pct
FROM hourly_base;

-- B2. Daily Aggregated Market Analytics (Derived from fact_klines_min since fact_klines_daily is unpopulated)
CREATE OR REPLACE VIEW vw_analytics_klines_daily AS
SELECT
    open_time::date AS kline_date,
    symbol,
    (ARRAY_AGG(open ORDER BY open_time ASC))[1] AS open_price,
    MAX(high) AS high_price,
    MIN(low) AS low_price,
    (ARRAY_AGG(close ORDER BY open_time DESC))[1] AS close_price,
    SUM(volume) AS total_volume,
    SUM(quote_volume) AS total_quote_volume,
    SUM(number_of_trades) AS total_trades,
    ROUND((((ARRAY_AGG(close ORDER BY open_time DESC))[1] - (ARRAY_AGG(open ORDER BY open_time ASC))[1])
        / NULLIF((ARRAY_AGG(open ORDER BY open_time ASC))[1], 0) * 100)::numeric, 4) AS daily_return_pct,
    COUNT(*) AS minute_bars
FROM fact_klines_min
GROUP BY 1, 2;

-- C. Trade Analytics (1-Minute Bucketed Market Trades)
CREATE OR REPLACE VIEW vw_analytics_trades_1m AS
SELECT
    date_trunc('minute', trade_time) AS minute_time,
    symbol,
    COUNT(*) AS trade_count,
    SUM(quantity) AS total_volume,
    SUM(quote_quantity) AS total_quote_volume,
    SUM(CASE WHEN is_buyer_maker = FALSE THEN quantity ELSE 0 END) AS taker_buy_volume,
    SUM(CASE WHEN is_buyer_maker = TRUE THEN quantity ELSE 0 END) AS taker_sell_volume,
    AVG(quantity) AS avg_trade_size,
    AVG(price) AS avg_trade_price
FROM fact_market_trades
GROUP BY 1, 2;

-- D. Order Book Analytics (Top-of-Book Spread, Depth & Imbalance)
CREATE OR REPLACE VIEW vw_analytics_order_book AS
SELECT
    event_time,
    date_trunc('minute', event_time) AS minute_time,
    symbol,
    best_bid_price,
    best_ask_price,
    best_bid_qty,
    best_ask_qty,
    bid_ask_spread,
    mid_price,
    ROUND((bid_ask_spread / NULLIF(mid_price, 0) * 10000)::numeric, 4) AS spread_bps,
    ROUND((bid_ask_spread / NULLIF(mid_price, 0) * 100)::numeric, 6) AS spread_pct,
    (best_bid_qty + best_ask_qty) AS total_top_depth,
    ROUND(((best_bid_qty - best_ask_qty) / NULLIF(best_bid_qty + best_ask_qty, 0))::numeric, 4) AS order_book_imbalance
FROM fact_order_book_snapshots;

-- E. Streaming Monitoring & Data Freshness
CREATE OR REPLACE VIEW vw_analytics_streaming_health AS
SELECT
    'fact_klines_min' AS stream_name,
    symbol,
    COUNT(*) AS total_rows,
    MAX(open_time) AS latest_event_time,
    MAX(processed_at) AS latest_processed_at,
    ROUND(EXTRACT(EPOCH FROM ((NOW() AT TIME ZONE 'UTC') - MAX(open_time)))::numeric, 1) AS freshness_lag_seconds
FROM fact_klines_min
GROUP BY symbol
UNION ALL
SELECT
    'fact_market_trades' AS stream_name,
    symbol,
    COUNT(*) AS total_rows,
    MAX(trade_time) AS latest_event_time,
    MAX(processed_at) AS latest_processed_at,
    ROUND(EXTRACT(EPOCH FROM ((NOW() AT TIME ZONE 'UTC') - MAX(trade_time)))::numeric, 1) AS freshness_lag_seconds
FROM fact_market_trades
GROUP BY symbol
UNION ALL
SELECT
    'fact_order_book_snapshots' AS stream_name,
    symbol,
    COUNT(*) AS total_rows,
    MAX(event_time) AS latest_event_time,
    MAX(processed_at) AS latest_processed_at,
    ROUND(EXTRACT(EPOCH FROM ((NOW() AT TIME ZONE 'UTC') - MAX(event_time)))::numeric, 1) AS freshness_lag_seconds
FROM fact_order_book_snapshots
GROUP BY symbol
UNION ALL
SELECT
    'fact_ticker_snapshots' AS stream_name,
    symbol,
    COUNT(*) AS total_rows,
    MAX(snapshot_time) AS latest_event_time,
    MAX(processed_at) AS latest_processed_at,
    ROUND(EXTRACT(EPOCH FROM ((NOW() AT TIME ZONE 'UTC') - MAX(snapshot_time)))::numeric, 1) AS freshness_lag_seconds
FROM fact_ticker_snapshots
GROUP BY symbol;

-- F. ML Prediction Analytics (Live/Published Predictions from fact_predictions)
CREATE OR REPLACE VIEW vw_analytics_ml_predictions AS
SELECT
    prediction_id,
    open_time,
    symbol,
    current_close,
    predicted_direction,
    prediction_probability,
    model_version,
    SPLIT_PART(model_version, '_', 1) AS model_name,
    COALESCE(NULLIF(REGEXP_REPLACE(SPLIT_PART(model_version, '_', 2), '[^0-9]', '', 'g'), '')::int, 5) AS horizon_min,
    CASE WHEN predicted_direction = 'UP' THEN 1 ELSE 0 END AS is_up_prediction,
    ABS(prediction_probability - 0.5) * 2.0 AS confidence_margin,
    created_at
FROM fact_predictions;

-- Phase 6: ML Outcome Tracking (Only resolves once target horizon candle exists)
CREATE OR REPLACE VIEW vw_analytics_ml_outcomes AS
SELECT
    p.prediction_id,
    p.open_time,
    p.symbol,
    p.horizon_min,
    p.open_time + (p.horizon_min * INTERVAL '1 minute') AS target_open_time,
    p.current_close AS reference_close,
    k.close AS actual_future_close,
    p.predicted_direction,
    p.prediction_probability,
    p.model_version,
    p.model_name,
    CASE
        WHEN k.close IS NULL THEN NULL
        WHEN k.close > p.current_close THEN 'UP'
        ELSE 'DOWN'
    END AS actual_direction,
    CASE
        WHEN k.close IS NULL THEN NULL
        WHEN (k.close > p.current_close AND p.predicted_direction = 'UP')
          OR (k.close <= p.current_close AND p.predicted_direction = 'DOWN') THEN 1
        ELSE 0
    END AS is_correct,
    CASE
        WHEN k.close IS NULL THEN 'PENDING'
        ELSE 'RESOLVED'
    END AS outcome_status,
    ROUND(((k.close - p.current_close) / NULLIF(p.current_close, 0) * 10000)::numeric, 2) AS realized_return_bps
FROM vw_analytics_ml_predictions p
LEFT JOIN fact_klines_min k
  ON k.symbol = p.symbol
 AND k.open_time = p.open_time + (p.horizon_min * INTERVAL '1 minute');

-- G. ML Model Performance (Offline Phase 3G.3 Benchmark Metrics — Strictly Separate from Live Predictions)
CREATE OR REPLACE VIEW vw_analytics_ml_model_performance AS
SELECT * FROM (VALUES
    ('phase3g3_test', 'logreg', 5, 'ALL',     77500, 0.5283::numeric(6,4), 0.5321::numeric(6,4), 0.5256::numeric(6,4), 0.5140::numeric(6,4), 0.5114::numeric(6,4), 0.5352::numeric(6,4), 0.5230::numeric(6,4), 0.2496::numeric(6,4), 20157, 19259, 20575, 17509, 0.2315::numeric(6,4), -10.15::numeric(8,2), 'offline_90d_test_split'),
    ('phase3g3_test', 'rf',     5, 'ALL',     77500, 0.5329::numeric(6,4), 0.5358::numeric(6,4), 0.5254::numeric(6,4), 0.5140::numeric(6,4), 0.5120::numeric(6,4), 0.5016::numeric(6,4), 0.5067::numeric(6,4), 0.2491::numeric(6,4), 18892, 18007, 21827, 18774, 0.2462::numeric(6,4), -10.04::numeric(8,2), 'offline_90d_test_split'),
    ('phase3g3_test', 'gbt',    5, 'ALL',     77500, 0.5217::numeric(6,4), 0.5291::numeric(6,4), 0.5205::numeric(6,4), 0.5140::numeric(6,4), 0.5070::numeric(6,4), 0.4812::numeric(6,4), 0.4937::numeric(6,4), 0.2496::numeric(6,4), 18123, 17621, 22213, 19543, 0.2428::numeric(6,4), -10.12::numeric(8,2), 'offline_90d_test_split'),
    ('phase3g3_test', 'rf',     5, 'BTCUSDT', 19375, NULL::numeric(6,4),   0.5368::numeric(6,4), 0.5272::numeric(6,4), 0.5111::numeric(6,4), 0.5166::numeric(6,4), 0.5110::numeric(6,4), 0.5138::numeric(6,4), 0.2490::numeric(6,4),  4840,  4529,  5374,  4632, NULL::numeric(6,4),   NULL::numeric(8,2),   'offline_90d_test_split'),
    ('phase3g3_test', 'rf',     5, 'ETHUSDT', 19375, NULL::numeric(6,4),   0.5458::numeric(6,4), 0.5333::numeric(6,4), 0.5020::numeric(6,4), 0.5332::numeric(6,4), 0.5047::numeric(6,4), 0.5185::numeric(6,4), 0.2487::numeric(6,4),  4869,  4263,  5464,  4779, NULL::numeric(6,4),   NULL::numeric(8,2),   'offline_90d_test_split'),
    ('phase3g3_test', 'rf',     5, 'SOLUSDT', 19375, NULL::numeric(6,4),   0.5297::numeric(6,4), 0.5208::numeric(6,4), 0.5286::numeric(6,4), 0.4917::numeric(6,4), 0.4956::numeric(6,4), 0.4936::numeric(6,4), 0.2493::numeric(6,4),  4526,  4678,  5564,  4607, NULL::numeric(6,4),   NULL::numeric(8,2),   'offline_90d_test_split'),
    ('phase3g3_test', 'rf',     5, 'BNBUSDT', 19375, NULL::numeric(6,4),   0.5315::numeric(6,4), 0.5204::numeric(6,4), 0.5142::numeric(6,4), 0.5065::numeric(6,4), 0.4947::numeric(6,4), 0.5006::numeric(6,4), 0.2493::numeric(6,4),  4657,  4537,  5425,  4756, NULL::numeric(6,4),   NULL::numeric(8,2),   'offline_90d_test_split'),
    ('phase3g3_test', 'logreg', 5, 'BTCUSDT', 19375, NULL::numeric(6,4),   0.5347::numeric(6,4), 0.5305::numeric(6,4), 0.5111::numeric(6,4), 0.5185::numeric(6,4), 0.5535::numeric(6,4), 0.5355::numeric(6,4), 0.2496::numeric(6,4),  5243,  4868,  5035,  4229, NULL::numeric(6,4),   NULL::numeric(8,2),   'offline_90d_test_split'),
    ('phase3g3_test', 'logreg', 5, 'ETHUSDT', 19375, NULL::numeric(6,4),   0.5434::numeric(6,4), 0.5342::numeric(6,4), 0.5020::numeric(6,4), 0.5319::numeric(6,4), 0.5395::numeric(6,4), 0.5357::numeric(6,4), 0.2490::numeric(6,4),  5205,  4581,  5146,  4443, NULL::numeric(6,4),   NULL::numeric(8,2),   'offline_90d_test_split'),
    ('phase3g3_test', 'logreg', 5, 'SOLUSDT', 19375, NULL::numeric(6,4),   0.5239::numeric(6,4), 0.5173::numeric(6,4), 0.5286::numeric(6,4), 0.4887::numeric(6,4), 0.5189::numeric(6,4), 0.5033::numeric(6,4), 0.2499::numeric(6,4),  4739,  4958,  5284,  4394, NULL::numeric(6,4),   NULL::numeric(8,2),   'offline_90d_test_split'),
    ('phase3g3_test', 'logreg', 5, 'BNBUSDT', 19375, NULL::numeric(6,4),   0.5268::numeric(6,4), 0.5203::numeric(6,4), 0.5142::numeric(6,4), 0.5060::numeric(6,4), 0.5280::numeric(6,4), 0.5168::numeric(6,4), 0.2497::numeric(6,4),  4970,  4852,  5110,  4443, NULL::numeric(6,4),   NULL::numeric(8,2),   'offline_90d_test_split'),
    ('phase3g3_test', 'gbt',    5, 'BTCUSDT', 19375, NULL::numeric(6,4),   0.5334::numeric(6,4), 0.5251::numeric(6,4), 0.5111::numeric(6,4), 0.5148::numeric(6,4), 0.4952::numeric(6,4), 0.5048::numeric(6,4), 0.2495::numeric(6,4),  4691,  4421,  5482,  4781, NULL::numeric(6,4),   NULL::numeric(8,2),   'offline_90d_test_split'),
    ('phase3g3_test', 'gbt',    5, 'ETHUSDT', 19375, NULL::numeric(6,4),   0.5370::numeric(6,4), 0.5242::numeric(6,4), 0.5020::numeric(6,4), 0.5240::numeric(6,4), 0.4847::numeric(6,4), 0.5036::numeric(6,4), 0.2490::numeric(6,4),  4676,  4247,  5480,  4972, NULL::numeric(6,4),   NULL::numeric(8,2),   'offline_90d_test_split'),
    ('phase3g3_test', 'gbt',    5, 'SOLUSDT', 19375, NULL::numeric(6,4),   0.5219::numeric(6,4), 0.5141::numeric(6,4), 0.5286::numeric(6,4), 0.4841::numeric(6,4), 0.4675::numeric(6,4), 0.4757::numeric(6,4), 0.2502::numeric(6,4),  4270,  4551,  5691,  4863, NULL::numeric(6,4),   NULL::numeric(8,2),   'offline_90d_test_split'),
    ('phase3g3_test', 'gbt',    5, 'BNBUSDT', 19375, NULL::numeric(6,4),   0.5243::numeric(6,4), 0.5185::numeric(6,4), 0.5142::numeric(6,4), 0.5047::numeric(6,4), 0.4766::numeric(6,4), 0.4902::numeric(6,4), 0.2499::numeric(6,4),  4486,  4402,  5560,  4927, NULL::numeric(6,4),   NULL::numeric(8,2),   'offline_90d_test_split')
) AS t(
    model_version, model_name, horizon_min, symbol, eval_samples,
    val_auc, test_auc, test_accuracy, majority_baseline_accuracy,
    precision_score, recall_score, f1_score, brier_score,
    tp, fp, tn, fn, backtest_net_win_rate, backtest_mean_net_bps, evaluation_scope
);

-- H. Multi-Interval OHLCV View for Interactive Candlestick & Coin Analysis
-- Derives 5m, 15m, 1h, 4h, 1d intervals from 1m fact_klines_min using true OHLCV aggregation:
--   open = first open, high = max high, low = min low, close = last close, volume = sum(volume).
CREATE OR REPLACE VIEW vw_analytics_ohlcv_intervals AS
WITH bounds AS (
    SELECT MAX(open_time) AS max_ts FROM fact_klines_min
),
bucketed AS (
    SELECT
        '1m'::varchar(4) AS interval_label,
        0 AS interval_order,
        date_trunc('minute', k.open_time) AS bucket_time,
        k.symbol, k.open_time, k.open, k.high, k.low, k.close, k.volume, k.quote_volume, k.number_of_trades
    FROM fact_klines_min k, bounds b
    WHERE k.open_time >= b.max_ts - INTERVAL '2 hours'
    UNION ALL
    SELECT
        '5m'::varchar(4) AS interval_label,
        1 AS interval_order,
        (TIMESTAMP 'epoch' + (FLOOR(EXTRACT(EPOCH FROM k.open_time) / 300) * 300) * INTERVAL '1 second') AS bucket_time,
        k.symbol, k.open_time, k.open, k.high, k.low, k.close, k.volume, k.quote_volume, k.number_of_trades
    FROM fact_klines_min k, bounds b
    WHERE k.open_time >= b.max_ts - INTERVAL '8 hours'
    UNION ALL
    SELECT
        '15m'::varchar(4) AS interval_label,
        2 AS interval_order,
        (TIMESTAMP 'epoch' + (FLOOR(EXTRACT(EPOCH FROM k.open_time) / 900) * 900) * INTERVAL '1 second') AS bucket_time,
        k.symbol, k.open_time, k.open, k.high, k.low, k.close, k.volume, k.quote_volume, k.number_of_trades
    FROM fact_klines_min k, bounds b
    WHERE k.open_time >= b.max_ts - INTERVAL '24 hours'
    UNION ALL
    SELECT
        '1h'::varchar(4) AS interval_label,
        3 AS interval_order,
        date_trunc('hour', k.open_time) AS bucket_time,
        k.symbol, k.open_time, k.open, k.high, k.low, k.close, k.volume, k.quote_volume, k.number_of_trades
    FROM fact_klines_min k, bounds b
    WHERE k.open_time >= b.max_ts - INTERVAL '4 days'
    UNION ALL
    SELECT
        '4h'::varchar(4) AS interval_label,
        4 AS interval_order,
        (TIMESTAMP 'epoch' + (FLOOR(EXTRACT(EPOCH FROM k.open_time) / 14400) * 14400) * INTERVAL '1 second') AS bucket_time,
        k.symbol, k.open_time, k.open, k.high, k.low, k.close, k.volume, k.quote_volume, k.number_of_trades
    FROM fact_klines_min k, bounds b
    WHERE k.open_time >= b.max_ts - INTERVAL '16 days'
    UNION ALL
    SELECT
        '1d'::varchar(4) AS interval_label,
        5 AS interval_order,
        date_trunc('day', k.open_time) AS bucket_time,
        k.symbol, k.open_time, k.open, k.high, k.low, k.close, k.volume, k.quote_volume, k.number_of_trades
    FROM fact_klines_min k, bounds b
    WHERE k.open_time >= b.max_ts - INTERVAL '90 days'
),
agg AS (
    SELECT
        interval_label,
        interval_order,
        bucket_time,
        symbol,
        (ARRAY_AGG(open ORDER BY open_time ASC))[1] AS open_price,
        MAX(high) AS high_price,
        MIN(low) AS low_price,
        (ARRAY_AGG(close ORDER BY open_time DESC))[1] AS close_price,
        SUM(volume) AS total_volume,
        SUM(quote_volume) AS total_quote_volume,
        SUM(number_of_trades) AS total_trades,
        COUNT(*) AS source_1m_bars
    FROM bucketed
    GROUP BY interval_label, interval_order, bucket_time, symbol
),
scaled AS (
    SELECT
        *,
        MIN(low_price) OVER (PARTITION BY symbol, interval_label) AS win_min_low,
        MAX(high_price) OVER (PARTITION BY symbol, interval_label) AS win_max_high,
        MAX(total_volume) OVER (PARTITION BY symbol, interval_label) AS win_max_vol
    FROM agg
)
SELECT
    interval_label,
    interval_order,
    bucket_time,
    TO_CHAR(bucket_time, 'MM-DD HH24:MI') AS bucket_label,
    symbol,
    open_price,
    high_price,
    low_price,
    close_price,
    total_volume,
    total_quote_volume,
    total_trades,
    source_1m_bars,
    ROUND(((close_price - open_price) / NULLIF(open_price, 0) * 100)::numeric, 4) AS return_pct,
    ROUND(((high_price - low_price) / NULLIF(open_price, 0) * 100)::numeric, 4) AS range_volatility_pct,
    CASE WHEN close_price >= open_price THEN 'BULLISH' ELSE 'BEARISH' END AS candle_direction,
    CASE WHEN close_price >= open_price THEN '#35C7C0' ELSE '#FF5A5F' END AS candle_color,
    ROUND((((low_price - win_min_low) / NULLIF(win_max_high - win_min_low, 0)) * 100)::numeric, 2) AS wick_bottom_pct,
    ROUND((((high_price - low_price) / NULLIF(win_max_high - win_min_low, 0)) * 100)::numeric, 2) AS wick_height_pct,
    ROUND((((LEAST(open_price, close_price) - win_min_low) / NULLIF(win_max_high - win_min_low, 0)) * 100)::numeric, 2) AS body_bottom_pct,
    GREATEST(ROUND((((ABS(close_price - open_price)) / NULLIF(win_max_high - win_min_low, 0)) * 100)::numeric, 2), 1.50) AS body_height_pct,
    ROUND(((total_volume / NULLIF(win_max_vol, 0)) * 100)::numeric, 2) AS vol_height_pct,
    ROUND(win_min_low::numeric, 4) AS window_min_price,
    ROUND(win_max_high::numeric, 4) AS window_max_price
FROM scaled;

-- =============================================================================
-- 10. Real Volatility & Price-Spike Anomaly Detection (from Hourly OHLCV)
-- =============================================================================
CREATE OR REPLACE VIEW vw_analytics_anomalies AS
WITH latest_ref AS (
    SELECT MAX(hour_time) AS max_hour FROM vw_analytics_klines_hourly
),
flagged AS (
    SELECT
        h.hour_time,
        h.symbol,
        h.open_price,
        h.close_price,
        h.high_price,
        h.low_price,
        h.total_quote_volume,
        h.hourly_return_pct,
        h.hourly_range_volatility_pct,
        CASE
            WHEN h.hourly_range_volatility_pct >= 6.0 OR ABS(h.hourly_return_pct) >= 5.0 THEN 'HIGH'
            WHEN h.hourly_range_volatility_pct >= 3.0 OR ABS(h.hourly_return_pct) >= 2.5 THEN 'MEDIUM'
            ELSE 'LOW'
        END AS severity,
        CASE
            WHEN h.hourly_return_pct >= 2.5 THEN 'BULLISH_SPIKE'
            WHEN h.hourly_return_pct <= -2.5 THEN 'BEARISH_DROP'
            ELSE 'HIGH_RANGE_VOLATILITY'
        END AS anomaly_type
    FROM vw_analytics_klines_hourly h
    CROSS JOIN latest_ref r
    WHERE h.hour_time >= r.max_hour - INTERVAL '7 days'
      AND (h.hourly_range_volatility_pct >= 3.0 OR ABS(h.hourly_return_pct) >= 2.5)
)
SELECT
    hour_time,
    symbol,
    anomaly_type,
    severity,
    ROUND(open_price::numeric, 6) AS open_price,
    ROUND(close_price::numeric, 6) AS close_price,
    ROUND(hourly_return_pct::numeric, 3) AS hourly_return_pct,
    ROUND(hourly_range_volatility_pct::numeric, 3) AS hourly_range_volatility_pct,
    ROUND(total_quote_volume::numeric, 2) AS total_quote_volume
FROM flagged
ORDER BY hour_time DESC, hourly_range_volatility_pct DESC;

-- =============================================================================
-- 11. Unified Circular KPI Summary (Single-Row Real-Time Warehouse Metrics)
-- =============================================================================
CREATE OR REPLACE VIEW vw_analytics_unified_kpis AS
WITH mkt AS (
    SELECT
        COUNT(*) FILTER (WHERE latest_price IS NOT NULL) AS active_symbols,
        COUNT(*) AS total_symbols,
        COALESCE(SUM(quote_volume_24h), 0) AS total_volume_24h_usdt,
        COALESCE(SUM(trades_24h), 0) AS total_trades_24h,
        COALESCE(AVG(COALESCE(pct_change_24h, pct_change_1h)), 0) AS avg_price_change_24h_pct,
        COUNT(*) FILTER (WHERE COALESCE(pct_change_24h, pct_change_1h) > 0) AS bullish_count,
        COUNT(*) FILTER (WHERE COALESCE(pct_change_24h, pct_change_1h) < 0) AS bearish_count
    FROM vw_analytics_market_overview
),
candles AS (
    SELECT COALESCE(SUM(minute_bars), 0) AS total_candles
    FROM vw_analytics_klines_daily
),
anom AS (
    SELECT COUNT(*) AS anomaly_count_7d
    FROM vw_analytics_anomalies
),
metrics AS (
    SELECT
        mkt.active_symbols,
        mkt.total_symbols,
        ROUND((mkt.active_symbols * 100.0 / NULLIF(mkt.total_symbols, 0))::numeric, 1) AS active_pairs_pct,
        mkt.total_volume_24h_usdt,
        CASE
            WHEN mkt.total_volume_24h_usdt >= 1e9 THEN '$' || ROUND((mkt.total_volume_24h_usdt / 1e9)::numeric, 2)::text || 'B'
            WHEN mkt.total_volume_24h_usdt >= 1e6 THEN '$' || ROUND((mkt.total_volume_24h_usdt / 1e6)::numeric, 1)::text || 'M'
            ELSE '$' || ROUND(mkt.total_volume_24h_usdt::numeric, 0)::text
        END AS total_volume_24h_label,
        mkt.total_trades_24h,
        candles.total_candles,
        CASE
            WHEN candles.total_candles >= 1e6 THEN ROUND((candles.total_candles / 1e6)::numeric, 2)::text || 'M'
            WHEN candles.total_candles >= 1e3 THEN ROUND((candles.total_candles / 1e3)::numeric, 1)::text || 'K'
            ELSE candles.total_candles::text
        END AS total_candles_label,
        ROUND(mkt.avg_price_change_24h_pct::numeric, 2) AS avg_price_change_24h_pct,
        ROUND((mkt.bullish_count * 100.0 / NULLIF(mkt.active_symbols, 0))::numeric, 1) AS bullish_pct,
        ROUND((mkt.bearish_count * 100.0 / NULLIF(mkt.active_symbols, 0))::numeric, 1) AS bearish_pct,
        anom.anomaly_count_7d
    FROM mkt, candles, anom
)
SELECT
    *,
    -- SVG circle circumference = 2 * pi * 36 = 226.19
    ROUND((226.19 * (1.0 - LEAST(GREATEST(active_pairs_pct, 0), 100) / 100.0))::numeric, 2) AS ring_active_offset,
    ROUND((226.19 * (1.0 - LEAST(GREATEST(bullish_pct, 0), 100) / 100.0))::numeric, 2) AS ring_bullish_offset,
    ROUND((226.19 * (1.0 - LEAST(GREATEST(bearish_pct, 0), 100) / 100.0))::numeric, 2) AS ring_bearish_offset,
    ROUND((226.19 * (1.0 - LEAST(GREATEST(ABS(avg_price_change_24h_pct) * 5.0, 5), 100) / 100.0))::numeric, 2) AS ring_avg_chg_offset,
    ROUND((226.19 * (1.0 - LEAST(GREATEST(anomaly_count_7d * 100.0 / 200.0, 8), 100) / 100.0))::numeric, 2) AS ring_anom_offset
FROM metrics;


