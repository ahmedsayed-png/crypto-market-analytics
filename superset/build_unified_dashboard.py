import json
import uuid
from superset.app import create_app

PURE_BLACK_CSS = """
/* === CRYPTO MARKET INTELLIGENCE — PURE BLACK PREMIUM THEME === */
html, body, #app, .dashboard, .dashboard-content, .grid-container, .dragdroppable-tab,
.ant-layout, .ant-layout-content {
  background-color: #050505 !important;
  color: #f3f4f6 !important;
  font-family: 'Inter', -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif !important;
}

/* Top Superset Navbar & Dashboard Header Bar */
header, .navbar, .ant-menu-horizontal, [data-test="top-header"],
.dashboard-header, .dashboard-header-container, .dashboard-header-wrapper,
.header-with-actions, [data-test="dashboard-header"] {
  background-color: #080808 !important;
  border-bottom: 1px solid #1f1f1f !important;
  color: #f3f4f6 !important;
}

header a, .navbar a, .ant-menu-item, .ant-menu-submenu-title,
.dashboard-header-container *, .dashboard-header-wrapper *,
.header-with-actions *, [data-test="dashboard-header"] * {
  color: #e5e7eb !important;
}

.dashboard-header-container button, .header-with-actions button,
[data-test="dashboard-header"] button {
  background-color: #141414 !important;
  border-color: #2e2e2e !important;
  color: #22d3ee !important;
}

/* Metadata Pill ("Not available / Last modified") & Chart Filter-Count Badges */
.title-panel > div > div,
.header-with-actions .title-panel div[class*="css-"],
.filter-counts,
.filter-counts span,
.filter-counts svg {
  background-color: #161616 !important;
  border-color: #2c2c2c !important;
  color: #22d3ee !important;
}

.ant-select-clear {
  background-color: #141414 !important;
  color: #9ca3af !important;
}

/* Native Filter Time-Range "No filter" Trigger Box */
div.open .ant-form-item-control div[class*="css-"],
div.open .ant-form-item-control [role="button"] {
  background-color: #141414 !important;
  border-color: #2c2c2c !important;
  color: #f3f4f6 !important;
}

/* Native Filter Left Sidebar (all open/closed states & sticky footer) */
div.open:has(.ant-select),
div.open:has(.ant-select) > div,
div.open:has(.ant-select) > div > div,
aside,
[data-test="filter-bar"],
[data-test="dashboard-filters-panel"],
.filter-bar-container,
.ant-layout-sider,
.ant-layout-sider-children {
  background-color: #0a0a0a !important;
  background-image: none !important;
  border-color: #1f1f1f !important;
  color: #f3f4f6 !important;
}

div.open:has(.ant-select) * {
  background-image: none !important;
}

div.open:has(.ant-select) {
  border-right: 1px solid #222222 !important;
}

div.open:has(.ant-select) label,
div.open:has(.ant-select) span,
div.open:has(.ant-select) h4 {
  color: #d1d5db !important;
}

div.open:has(.ant-select) .ant-select-selector,
div.open:has(.ant-select) .ant-picker,
div.open:has(.ant-select) input,
[data-test="date-filter-control"],
.ant-input,
.dt-controls input,
.dt-controls select,
.ant-select-dropdown {
  background-color: #141414 !important;
  border-color: #2c2c2c !important;
  color: #ffffff !important;
}

.ant-select-item-option-content {
  color: #e5e7eb !important;
}

.ant-select-item-option-active,
.ant-select-item-option-selected {
  background-color: #1e293b !important;
  color: #22d3ee !important;
}

div.open:has(.ant-select) .ant-select-arrow,
div.open:has(.ant-select) .ant-picker-suffix {
  color: #9ca3af !important;
}

div.open:has(.ant-select) button {
  background-color: #164e63 !important;
  border-color: #22d3ee !important;
  color: #ffffff !important;
}

div.open:has(.ant-select) button[disabled] {
  background-color: #181818 !important;
  border-color: #2a2a2a !important;
  color: #6b7280 !important;
}

/* Chart Containers & Inner Surfaces */
.dashboard-component-chart-holder,
.chart-container,
.slice_container {
  background-color: #111111 !important;
  border: 1px solid #242424 !important;
  border-radius: 12px !important;
  box-shadow: 0 8px 24px rgba(0, 0, 0, 0.55) !important;
}

.chart-container > div,
.slice_container > div {
  background-color: #111111 !important;
}

/* Chart Titles & Headers */
.header-title,
.header-title a,
.header-title span,
.chart-header .header-title {
  color: #ffffff !important;
  font-weight: 600 !important;
  letter-spacing: 0.01em !important;
}

/* Markdown Section Headers */
.dashboard-markdown {
  background-color: transparent !important;
  border: none !important;
  box-shadow: none !important;
}

.dashboard-markdown code {
  background-color: #181818 !important;
  color: #22d3ee !important;
  border: 1px solid #2e2e2e !important;
  padding: 2px 7px !important;
  border-radius: 5px !important;
}

/* Tables Dark Styling */
.superset-list-view,
.table-condensed,
table.table,
.rt-table,
.ant-table,
.ant-table-container,
.ant-table-thead > tr > th,
.ant-table-tbody > tr > td,
.ant-pagination {
  background-color: #111111 !important;
  color: #e5e7eb !important;
  border-color: #242424 !important;
}

table.table thead th,
.ant-table-thead > tr > th {
  background-color: #161616 !important;
  color: #22d3ee !important;
  font-weight: 600 !important;
  border-bottom: 1px solid #2a2a2a !important;
}

table.table tbody tr:hover td,
.ant-table-tbody > tr.ant-table-row:hover > td {
  background-color: #1a1a1a !important;
}

.dt-pagination .pagination > li > a,
.dt-pagination .pagination > li > span {
  background-color: #181818 !important;
  border-color: #2a2a2a !important;
  color: #d1d5db !important;
}

/* Badges, Popovers, Tooltips */
.ant-badge, .ant-tag, [data-test="applied-filter-count"] {
  background-color: #181818 !important;
  border-color: #22d3ee !important;
  color: #22d3ee !important;
}

.ant-popover-inner, .ant-tooltip-inner {
  background-color: #181818 !important;
  color: #f3f4f6 !important;
  border: 1px solid #333333 !important;
}

/* Ensure Candlestick Handlebars Container Renders Full OHLCV + Volume */
.cmi-candle-wrap {
  background: #141414 !important;
  border: 1px solid #262626 !important;
  border-radius: 10px !important;
  padding: 12px 14px !important;
  color: #ffffff !important;
}
.cmi-candle-topbar {
  display: flex !important;
  justify-content: space-between !important;
  align-items: center !important;
  flex-wrap: wrap !important;
  gap: 8px !important;
  margin-bottom: 10px !important;
  font-size: 12px !important;
}
.cmi-plot-area {
  position: relative !important;
  display: flex !important;
  align-items: stretch !important;
  gap: 2px !important;
  height: 280px !important;
  padding: 8px 4px !important;
  background: repeating-linear-gradient(
    to bottom,
    #141414,
    #141414 55px,
    #1f1f1f 55px,
    #1f1f1f 56px
  ) !important;
  border-bottom: 1px solid #2c2c2c !important;
}
.cmi-col {
  position: relative !important;
  flex: 1 1 0 !important;
  min-width: 3px !important;
  height: 100% !important;
}
.cmi-col:hover {
  background: rgba(34, 211, 238, 0.08) !important;
}
.cmi-wick {
  position: absolute !important;
  left: 50% !important;
  width: 1.5px !important;
  transform: translateX(-50%) !important;
  border-radius: 1px !important;
}
.cmi-body {
  position: absolute !important;
  left: 12% !important;
  right: 12% !important;
  min-height: 2px !important;
  border-radius: 1.5px !important;
}
.cmi-vol-area {
  display: flex !important;
  align-items: flex-end !important;
  gap: 2px !important;
  height: 75px !important;
  padding: 6px 4px 0 4px !important;
}
.cmi-vol-col {
  flex: 1 1 0 !important;
  min-width: 3px !important;
  height: 100% !important;
  display: flex !important;
  align-items: flex-end !important;
}
.cmi-vol-bar {
  width: 100% !important;
  min-height: 2px !important;
  opacity: 0.72 !important;
  border-radius: 1px 1px 0 0 !important;
}

/* Circular KPI Ring Grid (Pure CSS + Divs, DOMPurify-Safe) */
.cmi-kpi-grid {
  display: grid !important;
  grid-template-columns: repeat(6, minmax(145px, 1fr)) !important;
  gap: 16px !important;
  padding: 8px 6px !important;
  background: #111111 !important;
}
@media (max-width: 1200px) {
  .cmi-kpi-grid { grid-template-columns: repeat(3, minmax(145px, 1fr)) !important; }
}
.cmi-kpi-card {
  background: linear-gradient(180deg, #0d0d0d 0%, #070707 100%) !important;
  border: 1px solid #242424 !important;
  border-radius: 16px !important;
  padding: 18px 10px 14px 10px !important;
  display: flex !important;
  flex-direction: column !important;
  align-items: center !important;
  text-align: center !important;
  box-shadow: inset 0 1px 0 rgba(255, 255, 255, 0.04), 0 6px 18px rgba(0, 0, 0, 0.45) !important;
}
.cmi-kpi-card:hover {
  border-color: #22d3ee !important;
}
.cmi-ring-outer {
  width: 106px !important;
  height: 106px !important;
  border-radius: 50% !important;
  display: flex !important;
  align-items: center !important;
  justify-content: center !important;
  margin-bottom: 12px !important;
  padding: 8px !important;
  box-sizing: border-box !important;
  box-shadow: 0 0 18px rgba(34, 211, 238, 0.12) !important;
}
.cmi-ring-inner {
  width: 100% !important;
  height: 100% !important;
  border-radius: 50% !important;
  background: #080808 !important;
  border: 1px solid #1b1b1b !important;
  display: flex !important;
  flex-direction: column !important;
  align-items: center !important;
  justify-content: center !important;
}
.cmi-ring-val {
  font-size: 17px !important;
  font-weight: 800 !important;
  letter-spacing: -0.02em !important;
  line-height: 1.15 !important;
}
.cmi-ring-unit {
  font-size: 9.5px !important;
  text-transform: uppercase !important;
  letter-spacing: 0.06em !important;
  color: #9ca3af !important;
  margin-top: 3px !important;
}
.cmi-kpi-title {
  font-size: 12.5px !important;
  font-weight: 600 !important;
  color: #f3f4f6 !important;
  margin-bottom: 3px !important;
}
.cmi-kpi-sub {
  font-size: 11px !important;
  color: #9ca3af !important;
}
/* ML Market Direction Overview Cards */
.cmi-ml-grid {
  display: grid !important;
  grid-template-columns: repeat(2, minmax(130px, 1fr)) !important;
  gap: 12px !important;
  padding: 6px 4px !important;
}
.cmi-ml-card {
  background: #0a0a0a !important;
  border: 1px solid #242424 !important;
  border-radius: 12px !important;
  padding: 16px 12px !important;
  text-align: center !important;
}
.cmi-ml-val {
  font-size: 26px !important;
  font-weight: 800 !important;
  line-height: 1.2 !important;
}
.cmi-ml-lbl {
  font-size: 11.5px !important;
  color: #9ca3af !important;
  margin-top: 4px !important;
  text-transform: uppercase !important;
  letter-spacing: 0.04em !important;
}

/* SLICE 3 (Market Overview) Literal % Suffix & Positive/Negative Colors */
[data-test-chart-id="3"] tbody td:nth-child(3):not(.dt-is-null)::after,
[data-test-chart-id="3"] tbody td:nth-child(4):not(.dt-is-null)::after {
  content: "%";
}
[data-test-chart-id="3"] tbody td:nth-child(3):has(.cell-bar.positive),
[data-test-chart-id="3"] tbody td:nth-child(4):has(.cell-bar.positive) {
  color: #22c55e !important;
  font-weight: 600 !important;
}
[data-test-chart-id="3"] tbody td:nth-child(3):has(.cell-bar.negative),
[data-test-chart-id="3"] tbody td:nth-child(4):has(.cell-bar.negative) {
  color: #ff5a5f !important;
  font-weight: 600 !important;
}
"""

ML_DIR_HANDLEBARS_TEMPLATE = """
{{#if data.[0]}}
<div class="cmi-ml-grid">
  <div class="cmi-ml-card">
    <div class="cmi-ml-val" style="color:#22D3EE;">{{data.[0].total_predictions}}</div>
    <div class="cmi-ml-lbl">Total Predictions</div>
  </div>
  <div class="cmi-ml-card">
    <div class="cmi-ml-val" style="color:#A855F7;">{{data.[0].active_symbols}}</div>
    <div class="cmi-ml-lbl">Active Symbols</div>
  </div>
  <div class="cmi-ml-card">
    <div class="cmi-ml-val" style="color:#22C55E;">{{data.[0].up_predictions}}</div>
    <div class="cmi-ml-lbl">UP Predictions</div>
  </div>
  <div class="cmi-ml-card">
    <div class="cmi-ml-val" style="color:#FF5A5F;">{{data.[0].down_predictions}}</div>
    <div class="cmi-ml-lbl">DOWN Predictions</div>
  </div>
</div>
{{else}}
<div style="color:#9ca3af;padding:24px;text-align:center;">No live predictions in fact_predictions.</div>
{{/if}}
"""

KPI_STYLE_TEMPLATE = ""

KPI_HANDLEBARS_TEMPLATE = """
{{#if data.[0]}}
<div class="cmi-kpi-grid">
  <div class="cmi-kpi-card">
    <div class="cmi-ring-outer" style="background: conic-gradient(#22D3EE 100%, #1f2937 0);">
      <div class="cmi-ring-inner">
        <span class="cmi-ring-val" style="color:#22D3EE;">{{data.[0].total_volume_24h_label}}</span>
        <span class="cmi-ring-unit">24h USDT</span>
      </div>
    </div>
    <div class="cmi-kpi-title">24h Trading Volume</div>
    <div class="cmi-kpi-sub">{{data.[0].total_trades_24h}} Trades</div>
  </div>

  <div class="cmi-kpi-card">
    <div class="cmi-ring-outer" style="background: conic-gradient(#3B82F6 100%, #1f2937 0);">
      <div class="cmi-ring-inner">
        <span class="cmi-ring-val" style="color:#3B82F6;">{{data.[0].total_candles_label}}</span>
        <span class="cmi-ring-unit">1m Bars</span>
      </div>
    </div>
    <div class="cmi-kpi-title">Total Candles Stored</div>
    <div class="cmi-kpi-sub">PostgreSQL DW</div>
  </div>

  <div class="cmi-kpi-card">
    <div class="cmi-ring-outer" style="background: conic-gradient(#A855F7 {{data.[0].active_pairs_pct}}%, #1f2937 0);">
      <div class="cmi-ring-inner">
        <span class="cmi-ring-val" style="color:#A855F7;">{{data.[0].active_symbols}}/{{data.[0].total_symbols}}</span>
        <span class="cmi-ring-unit">{{data.[0].active_pairs_pct}}%</span>
      </div>
    </div>
    <div class="cmi-kpi-title">Active Trading Pairs</div>
    <div class="cmi-kpi-sub">Live Coverage</div>
  </div>

  <div class="cmi-kpi-card">
    <div class="cmi-ring-outer" style="background: conic-gradient(#35C7C0 25%, #1f2937 0);">
      <div class="cmi-ring-inner">
        <span class="cmi-ring-val" style="color:#35C7C0;">{{data.[0].avg_price_change_24h_pct}}%</span>
        <span class="cmi-ring-unit">Mean Δ</span>
      </div>
    </div>
    <div class="cmi-kpi-title">Avg Price Change</div>
    <div class="cmi-kpi-sub">Across Active Pairs</div>
  </div>

  <div class="cmi-kpi-card">
    <div class="cmi-ring-outer" style="background: conic-gradient(#22C55E {{data.[0].bullish_pct}}%, #FF5A5F 0);">
      <div class="cmi-ring-inner">
        <span class="cmi-ring-val" style="color:#22C55E;">{{data.[0].bullish_pct}}%</span>
        <span class="cmi-ring-unit">Bullish</span>
      </div>
    </div>
    <div class="cmi-kpi-title">Bullish vs Bearish</div>
    <div class="cmi-kpi-sub">Bearish: {{data.[0].bearish_pct}}%</div>
  </div>

  <div class="cmi-kpi-card">
    <div class="cmi-ring-outer" style="background: conic-gradient(#F59E0B 66%, #1f2937 0);">
      <div class="cmi-ring-inner">
        <span class="cmi-ring-val" style="color:#F59E0B;">{{data.[0].anomaly_count_7d}}</span>
        <span class="cmi-ring-unit">Events</span>
      </div>
    </div>
    <div class="cmi-kpi-title">Detected Anomalies</div>
    <div class="cmi-kpi-sub">7d Volatility Spikes</div>
  </div>
</div>
{{else}}
<div style="color:#9ca3af;padding:24px;text-align:center;">No KPI metrics returned.</div>
{{/if}}
"""


def get_or_create_dataset(db, database_id, table_name):
    from superset.connectors.sqla.models import SqlaTable
    ds = db.session.query(SqlaTable).filter_by(table_name=table_name, database_id=database_id).first()
    if not ds:
        ds = SqlaTable(table_name=table_name, database_id=database_id, schema="public")
        db.session.add(ds)
        db.session.flush()
    ds.fetch_metadata()
    return ds


def upsert_slice(db, slice_name, viz_type, ds, params_dict, query_context_dict):
    from superset.models.slice import Slice
    slc = db.session.query(Slice).filter_by(slice_name=slice_name).first()
    if not slc:
        slc = Slice(slice_name=slice_name)
        db.session.add(slc)
    slc.viz_type = viz_type
    slc.datasource_id = ds.id
    slc.datasource_type = "table"
    slc.params = json.dumps(params_dict)
    slc.query_context = json.dumps(query_context_dict)
    db.session.flush()
    return slc


def mk_markdown(key, md_text):
    return {
        "type": "MARKDOWN",
        "id": key,
        "children": [],
        "parents": ["ROOT_ID", "GRID_ID"],
        "meta": {"width": 12, "height": 8, "code": md_text},
    }


def mk_chart(key, slc, width=6, height=44):
    return {
        "type": "CHART",
        "id": key,
        "children": [],
        "parents": ["ROOT_ID", "GRID_ID"],
        "meta": {
            "width": width,
            "height": height,
            "chartId": slc.id,
            "sliceName": slc.slice_name,
            "uuid": str(slc.uuid),
        },
    }


def main():
    app = create_app()
    with app.app_context():
        from superset.extensions import db
        from superset.models.core import Database
        from superset.models.dashboard import Dashboard
        from superset.models.slice import Slice

        pg_db = db.session.query(Database).filter(Database.database_name.ilike("%crypto%")).first()
        if not pg_db:
            pg_db = db.session.query(Database).first()

        ds_kpis = get_or_create_dataset(db, pg_db.id, "vw_analytics_unified_kpis")
        ds_anom = get_or_create_dataset(db, pg_db.id, "vw_analytics_anomalies")

        # 1. Circular KPI Ring Chart (Handlebars + SVG)
        kpi_cols = [
            "total_volume_24h_label", "total_trades_24h", "total_candles_label",
            "active_symbols", "total_symbols", "active_pairs_pct",
            "avg_price_change_24h_pct", "bullish_pct", "bearish_pct",
            "anomaly_count_7d", "ring_active_offset", "ring_avg_chg_offset",
            "ring_bullish_offset", "ring_anom_offset",
        ]
        kpi_params = {
            "datasource": f"{ds_kpis.id}__table",
            "viz_type": "handlebars",
            "query_mode": "raw",
            "all_columns": kpi_cols,
            "row_limit": 1,
            "handlebarsTemplate": KPI_HANDLEBARS_TEMPLATE,
            "styleTemplate": KPI_STYLE_TEMPLATE,
        }
        kpi_qc = {
            "datasource": {"id": ds_kpis.id, "type": "table"},
            "force": False,
            "queries": [{"columns": kpi_cols, "row_limit": 1, "orderby": []}],
            "form_data": kpi_params,
            "result_format": "json",
            "result_type": "full",
        }
        slc_kpi = upsert_slice(db, "Unified — Circular Market KPIs", "handlebars", ds_kpis, kpi_params, kpi_qc)

        # 2. Anomaly Detection Table
        anom_cols = [
            "hour_time", "symbol", "anomaly_type", "severity",
            "hourly_return_pct", "hourly_range_volatility_pct", "total_quote_volume",
        ]
        anom_tbl_params = {
            "datasource": f"{ds_anom.id}__table",
            "viz_type": "table",
            "query_mode": "raw",
            "all_columns": anom_cols,
            "order_by_cols": ['["hour_time", false]'],
            "row_limit": 100,
            "page_length": 10,
            "include_search": True,
            "table_timestamp_format": "smart_date",
        }
        anom_tbl_qc = {
            "datasource": {"id": ds_anom.id, "type": "table"},
            "force": False,
            "queries": [{"columns": anom_cols, "row_limit": 100, "orderby": [["hour_time", False]]}],
            "form_data": anom_tbl_params,
            "result_format": "json",
            "result_type": "full",
        }
        slc_anom_tbl = upsert_slice(db, "Anomaly Detection — Volatility & Price Spikes (7d)", "table", ds_anom, anom_tbl_params, anom_tbl_qc)

        # 3. Anomaly Detection Bar Chart
        anom_bar_params = {
            "datasource": f"{ds_anom.id}__table",
            "viz_type": "echarts_timeseries_bar",
            "x_axis": "hour_time",
            "time_grain_sqla": "PT1H",
            "metrics": [{
                "expressionType": "SIMPLE",
                "column": {"column_name": "hourly_range_volatility_pct"},
                "aggregate": "MAX",
                "label": "Max Range Volatility %",
            }],
            "groupby": ["symbol"],
            "row_limit": 500,
            "color_scheme": "supersetColors",
            "show_legend": True,
        }
        anom_bar_qc = {
            "datasource": {"id": ds_anom.id, "type": "table"},
            "force": False,
            "queries": [{
                "columns": [{"columnType": "BASE_AXIS", "sqlExpression": "hour_time", "label": "hour_time", "expressionType": "SQL"}, "symbol"],
                "metrics": anom_bar_params["metrics"],
                "row_limit": 500,
                "orderby": [[anom_bar_params["metrics"][0], False]],
            }],
            "form_data": anom_bar_params,
            "result_format": "json",
            "result_type": "full",
        }
        slc_anom_bar = upsert_slice(db, "Anomaly Detection — Hourly Range Volatility (%) by Symbol", "echarts_timeseries_bar", ds_anom, anom_bar_params, anom_bar_qc)

        # Fetch existing working slices
        existing = {s.id: s for s in db.session.query(Slice).all()}
        needed_ids = [3, 4, 5, 6, 7, 8, 11, 12, 13, 14, 15, 17, 38, 41, 44, 45, 46]
        for nid in needed_ids:
            if nid not in existing:
                raise RuntimeError(f"Expected slice id={nid} missing")

        # Update SLICE 13 (Live Prediction History / Latest Predictions Table) to include horizon_min & page_length=10
        slc13 = existing[13]
        p13 = json.loads(slc13.params)
        p13["all_columns"] = [
            "open_time", "symbol", "predicted_direction", "horizon_min",
            "model_version", "prediction_probability", "current_close",
        ]
        p13["page_length"] = 10
        p13["include_search"] = True
        p13["table_timestamp_format"] = "smart_date"
        slc13.params = json.dumps(p13)
        if slc13.query_context:
            qc13 = json.loads(slc13.query_context)
            if qc13.get("queries"):
                qc13["queries"][0]["columns"] = p13["all_columns"]
            slc13.query_context = json.dumps(qc13)

        # Update SLICE 12 & SLICE 14 page_length=10 for clean scrollbar-free tables
        for sid_tbl in [12, 14]:
            st = existing[sid_tbl]
            pt = json.loads(st.params)
            pt["page_length"] = 10
            pt["table_timestamp_format"] = "smart_date"
            st.params = json.dumps(pt)

        # ML Market Direction Overview (Handlebars aggregate on vw_analytics_ml_predictions)
        ds_ml_pred = existing[12].datasource
        ml_dir_metrics = [
            {"expressionType": "SQL", "sqlExpression": "COUNT(*)", "label": "total_predictions"},
            {"expressionType": "SQL", "sqlExpression": "COUNT(DISTINCT symbol)", "label": "active_symbols"},
            {"expressionType": "SQL", "sqlExpression": "COALESCE(SUM(is_up_prediction), 0)", "label": "up_predictions"},
            {"expressionType": "SQL", "sqlExpression": "COALESCE(SUM(1 - is_up_prediction), 0)", "label": "down_predictions"},
        ]
        ml_dir_params = {
            "datasource": f"{ds_ml_pred.id}__table",
            "viz_type": "handlebars",
            "query_mode": "aggregate",
            "metrics": ml_dir_metrics,
            "groupby": [],
            "row_limit": 1,
            "handlebarsTemplate": ML_DIR_HANDLEBARS_TEMPLATE,
            "styleTemplate": "",
        }
        ml_dir_qc = {
            "datasource": {"id": ds_ml_pred.id, "type": "table"},
            "force": False,
            "queries": [{"columns": [], "metrics": ml_dir_metrics, "row_limit": 1, "orderby": []}],
            "form_data": ml_dir_params,
            "result_format": "json",
            "result_type": "full",
        }
        slc_ml_dir = upsert_slice(db, "ML — Market Direction Overview (UP vs DOWN)", "handlebars", ds_ml_pred, ml_dir_params, ml_dir_qc)

        # ML Prediction History Over Time (UP vs DOWN bar chart)
        ml_hist_metrics = [{"expressionType": "SQL", "sqlExpression": "COUNT(*)", "label": "Predictions"}]
        ml_hist_params = {
            "datasource": f"{ds_ml_pred.id}__table",
            "viz_type": "echarts_timeseries_bar",
            "x_axis": "open_time",
            "time_grain_sqla": "PT1M",
            "metrics": ml_hist_metrics,
            "groupby": ["predicted_direction"],
            "row_limit": 500,
            "color_scheme": "supersetColors",
            "show_legend": True,
        }
        ml_hist_qc = {
            "datasource": {"id": ds_ml_pred.id, "type": "table"},
            "force": False,
            "queries": [{
                "columns": [{"columnType": "BASE_AXIS", "sqlExpression": "open_time", "label": "open_time", "expressionType": "SQL"}, "predicted_direction"],
                "metrics": ml_hist_metrics,
                "row_limit": 500,
                "orderby": [[ml_hist_metrics[0], False]],
            }],
            "form_data": ml_hist_params,
            "result_format": "json",
            "result_type": "full",
        }
        slc_ml_hist = upsert_slice(db, "ML — Predictions Over Time (UP vs DOWN)", "echarts_timeseries_bar", ds_ml_pred, ml_hist_params, ml_hist_qc)

        # Update SLICE 3 (Market Overview) to display all 19 symbols cleanly without table scrollbars
        slc3 = existing[3]
        p3 = json.loads(slc3.params)
        p3["row_limit"] = 50
        p3["page_length"] = 25
        p3["column_config"] = {
            "pct_change_1h": {
                "d3NumberFormat": "+.3f",
                "colorPositiveNegative": True,
                "showCellBars": True,
            },
            "pct_change_24h": {
                "d3NumberFormat": "+.3f",
                "colorPositiveNegative": True,
                "showCellBars": True,
            },
        }
        slc3.params = json.dumps(p3)
        if slc3.query_context:
            qc3 = json.loads(slc3.query_context)
            if qc3.get("queries"):
                qc3["queries"][0]["row_limit"] = 50
            slc3.query_context = json.dumps(qc3)

        # Ensure live datasets have short cache_timeout (30s) so streaming updates appear promptly
        for ds_live in [ds_kpis, ds_anom]:
            ds_live.cache_timeout = 30
        from superset.connectors.sqla.models import SqlaTable
        for tbl_name in [
            "vw_analytics_market_overview",
            "vw_analytics_ohlcv_intervals",
            "vw_analytics_streaming_health",
            "vw_analytics_trades_1m",
        ]:
            t_obj = db.session.query(SqlaTable).filter_by(table_name=tbl_name, database_id=pg_db.id).first()
            if t_obj:
                t_obj.cache_timeout = 30

        # Build unified dashboard
        dash = db.session.query(Dashboard).filter_by(slug="crypto-market-intelligence").first()
        if not dash:
            dash = Dashboard(
                dashboard_title="Crypto Market Intelligence",
                slug="crypto-market-intelligence",
                published=True,
            )
            db.session.add(dash)
        else:
            dash.dashboard_title = "Crypto Market Intelligence"
            dash.published = True

        # Assemble Grid Layout
        pos = {
            "DASHBOARD_VERSION_KEY": "v2",
            "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
            "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
            "HEADER_ID": {
                "id": "HEADER_ID",
                "type": "HEADER",
                "meta": {"text": "Crypto Market Intelligence"},
            },
        }

        def add_row(row_id, items):
            row_children = []
            for key, node in items:
                node["parents"] = ["ROOT_ID", "GRID_ID", row_id]
                pos[key] = node
                row_children.append(key)
            pos[row_id] = {
                "type": "ROW",
                "id": row_id,
                "children": row_children,
                "parents": ["ROOT_ID", "GRID_ID"],
                "meta": {"background": "BACKGROUND_TRANSPARENT"},
            }
            pos["GRID_ID"]["children"].append(row_id)

        def section_banner(idx, title, subtitle):
            return (
                f"SEC_MD_{idx}",
                {
                    "type": "MARKDOWN",
                    "id": f"SEC_MD_{idx}",
                    "children": [],
                    "meta": {
                        "width": 12,
                        "height": 12,
                        "code": (
                            f"<div style='border-left:4px solid #22D3EE;padding:8px 14px;"
                            f"background:linear-gradient(90deg,rgba(34,211,238,0.10),transparent);border-radius:6px;'>"
                            f"<div style='font-size:15px;font-weight:700;color:#FFFFFF;letter-spacing:0.04em;'>{title}</div>"
                            f"<div style='font-size:12px;color:#9CA3AF;margin-top:2px;'>{subtitle}</div></div>"
                        ),
                    },
                },
            )

        # Top Hero Banner
        add_row("ROW_HERO", [(
            "HERO_MD",
            {
                "type": "MARKDOWN",
                "id": "HERO_MD",
                "children": [],
                "meta": {
                    "width": 12,
                    "height": 16,
                    "code": (
                        "<div style='padding:14px 20px;background:linear-gradient(135deg,#09121a 0%,#0b0b0b 60%,#111827 100%);"
                        "border:1px solid #1e293b;border-left:4px solid #22D3EE;border-radius:12px;'>"
                        "<div style='font-size:22px;font-weight:800;color:#FFFFFF;letter-spacing:0.03em;'>"
                        "CRYPTO MARKET INTELLIGENCE</div>"
                        "<div style='font-size:13px;color:#9CA3AF;margin-top:4px;'>"
                        "Unified Real-Time &amp; Historical Analytics &nbsp;•&nbsp; PostgreSQL DW &nbsp;•&nbsp; "
                        "Kafka &amp; Spark Streaming &nbsp;•&nbsp; Interactive Japanese Candlesticks</div></div>"
                    ),
                },
            },
        )])

        # Section 1: Market Overview (Circular KPIs)
        add_row("ROW_S1_HDR", [section_banner(1, "1. MARKET OVERVIEW — CIRCULAR KPI INDICATORS", "Live database metrics across active USDT pairs and historical 1m warehouse depth")])
        add_row("ROW_S1_KPI", [("CH_KPI", mk_chart("CH_KPI", slc_kpi, width=12, height=32))])

        # Section 2: Live Market Prices (All 19 Symbols + Broad Market Comparison)
        add_row("ROW_S2_HDR", [section_banner(2, "2. LIVE MARKET PRICES (ALL 19 SUPPORTED COINS)", "Latest spot prices, 1h changes, 24h turnover across all 19 pairs, and 30-day hourly price action")])
        add_row("ROW_S2_TBL", [("CH_S3", mk_chart("CH_S3", existing[3], width=12, height=92))])
        add_row("ROW_S2_TREND", [("CH_S4", mk_chart("CH_S4", existing[4], width=12, height=48))])

        # Section 3: Japanese Candlestick Analysis
        add_row("ROW_S3_HDR", [section_banner(3, "3. JAPANESE CANDLESTICK ANALYSIS", "Use Cryptocurrency, Time Interval (1m/5m/15m/1h/4h/1d), and Time Range filters in the left Filters bar")])
        add_row("ROW_S3_CANDLE", [("CH_S44", mk_chart("CH_S44", existing[44], width=12, height=58))])
        add_row("ROW_S3_SUB", [
            ("CH_S45", mk_chart("CH_S45", existing[45], width=6, height=42)),
            ("CH_S46", mk_chart("CH_S46", existing[46], width=6, height=42)),
        ])

        # Section 4: Trading Volume Analysis
        add_row("ROW_S4_HDR", [section_banner(4, "4. TRADING VOLUME ANALYSIS", "Hourly quote volume, 1m trade flow, and taker buy vs sell microstructure")])
        add_row("ROW_S4_CHARTS1", [
            ("CH_S5", mk_chart("CH_S5", existing[5], width=6, height=44)),
            ("CH_S7", mk_chart("CH_S7", existing[7], width=6, height=44)),
        ])
        add_row("ROW_S4_CHARTS2", [("CH_S8", mk_chart("CH_S8", existing[8], width=12, height=42))])

        # Section 5: Market Trends & Technical Indicators
        add_row("ROW_S5_HDR", [section_banner(5, "5. MARKET TRENDS & TECHNICAL INDICATORS", "Normalized Base-100 performance, 1m return correlation matrix, and intra-hour volatility")])
        add_row("ROW_S5_CHARTS1", [
            ("CH_S41", mk_chart("CH_S41", existing[41], width=6, height=46)),
            ("CH_S38", mk_chart("CH_S38", existing[38], width=6, height=46)),
        ])
        add_row("ROW_S5_CHARTS2", [("CH_S6", mk_chart("CH_S6", existing[6], width=12, height=42))])

        # Section 6: ML Predictions & Model Benchmarks
        add_row("ROW_S6_HDR", [section_banner(6, "6. ML PREDICTIONS & MODEL BENCHMARKS — DEPLOYED: Random Forest (rf_5m_phase3g3_test)", "Live 5m inference from fact_predictions (vw_analytics_ml_predictions) • Offline Phase 3G.3 Test AUC = 0.5358 (probabilities ~0.50 are experimental)")])
        add_row("ROW_S6_LIVE_TOP", [
            ("CH_ML_DIR", mk_chart("CH_ML_DIR", slc_ml_dir, width=6, height=40)),
            ("CH_ML_HIST", mk_chart("CH_ML_HIST", slc_ml_hist, width=6, height=40)),
        ])
        add_row("ROW_S6_LIVE_TBL", [
            ("CH_S13", mk_chart("CH_S13", existing[13], width=6, height=54)),
            ("CH_S12", mk_chart("CH_S12", existing[12], width=6, height=54)),
        ])
        add_row("ROW_S6_EVAL_OUT", [
            ("CH_S11", mk_chart("CH_S11", existing[11], width=6, height=54)),
            ("CH_S14", mk_chart("CH_S14", existing[14], width=6, height=54)),
        ])

        # Section 7: Rule-Based Anomaly Detection (SQL Thresholds, NOT ML)
        add_row("ROW_S7_HDR", [section_banner(7, "7. RULE-BASED ANOMALY DETECTION (SQL THRESHOLDS — NOT ML)", "Hourly volatility & price-spike events from vw_analytics_anomalies (range_vol >= 3.0% or |return| >= 2.5%; no Isolation Forest ML model implemented)")])
        add_row("ROW_S7_CHARTS", [
            ("CH_ANOM_TBL", mk_chart("CH_ANOM_TBL", slc_anom_tbl, width=6, height=52)),
            ("CH_ANOM_BAR", mk_chart("CH_ANOM_BAR", slc_anom_bar, width=6, height=52)),
        ])

        # Section 8: Data Pipeline Monitoring
        add_row("ROW_S8_HDR", [section_banner(8, "8. DATA PIPELINE MONITORING", "Streaming freshness lag (seconds) and daily 1m candle ingestion completeness")])
        add_row("ROW_S8_CHARTS", [
            ("CH_S15", mk_chart("CH_S15", existing[15], width=6, height=44)),
            ("CH_S17", mk_chart("CH_S17", existing[17], width=6, height=44)),
        ])

        # Attach all slices to dashboard
        all_dash_slices = [slc_kpi, slc_anom_tbl, slc_anom_bar, slc_ml_dir, slc_ml_hist] + [existing[i] for i in needed_ids]
        dash.slices = all_dash_slices
        dash.position_json = json.dumps(pos)
        dash.css = PURE_BLACK_CSS

        # Native Filters Configuration
        ds_candles = existing[44].datasource_id
        # Cryptocurrency scopes single-coin Candlestick + single-coin Microstructure + Anomaly + Live Prediction History/Outcomes
        # Market Overview (SLICE 3), Broad Comparisons (4, 5, 6, 38, 41), and ML Direction Overview (slc_ml_dir, SLICE 12) remain market-wide!
        symbol_charts = [7, 8, 13, 14, 44, 45, 46, slc_ml_hist.id, slc_anom_tbl.id, slc_anom_bar.id]
        interval_charts = [44, 45, 46]
        time_charts = [4, 5, 6, 7, 13, 14, 17, 44, 45, 46, slc_ml_hist.id, slc_anom_tbl.id, slc_anom_bar.id]
        model_charts = [12, 13, 14, slc_ml_dir.id, slc_ml_hist.id]

        all_slice_ids = [s.id for s in all_dash_slices]
        symbol_excluded = [sid for sid in all_slice_ids if sid not in symbol_charts]
        interval_excluded = [sid for sid in all_slice_ids if sid not in interval_charts]
        time_excluded = [sid for sid in all_slice_ids if sid not in time_charts]
        model_excluded = [sid for sid in all_slice_ids if sid not in model_charts]

        native_filters = [
            {
                "id": "NATIVE_FILTER-SYMBOL01",
                "name": "Cryptocurrency",
                "type": "NATIVE_FILTER",
                "filterType": "filter_select",
                "targets": [{"datasetId": ds_candles, "column": {"name": "symbol"}}],
                "defaultDataMask": {
                    "extraFormData": {"filters": [{"col": "symbol", "op": "IN", "val": ["BTCUSDT"]}]},
                    "filterState": {"value": ["BTCUSDT"]},
                },
                "controlValues": {
                    "enableEmptyFilter": False,
                    "multiSelect": False,
                    "defaultToFirstItem": True,
                    "searchAllOptions": True,
                    "sortAscending": True,
                },
                "scope": {"rootPath": ["ROOT_ID"], "excluded": symbol_excluded},
                "chartsInScope": symbol_charts,
                "tabsInScope": [],
            },
            {
                "id": "NATIVE_FILTER-INTRVL01",
                "name": "Time Interval",
                "type": "NATIVE_FILTER",
                "filterType": "filter_select",
                "targets": [{"datasetId": ds_candles, "column": {"name": "interval_label"}}],
                "defaultDataMask": {
                    "extraFormData": {"filters": [{"col": "interval_label", "op": "IN", "val": ["1h"]}]},
                    "filterState": {"value": ["1h"]},
                },
                "controlValues": {
                    "enableEmptyFilter": False,
                    "multiSelect": False,
                    "defaultToFirstItem": False,
                    "searchAllOptions": False,
                    "sortAscending": True,
                },
                "scope": {"rootPath": ["ROOT_ID"], "excluded": interval_excluded},
                "chartsInScope": interval_charts,
                "tabsInScope": [],
            },
            {
                "id": "NATIVE_FILTER-TIMERNG1",
                "name": "Time Range",
                "type": "NATIVE_FILTER",
                "filterType": "filter_time",
                "targets": [{}],
                "defaultDataMask": {"extraFormData": {}, "filterState": {}},
                "controlValues": {},
                "scope": {"rootPath": ["ROOT_ID"], "excluded": time_excluded},
                "chartsInScope": time_charts,
                "tabsInScope": [],
            },
            {
                "id": "NATIVE_FILTER-MODELVER",
                "name": "Model Version",
                "type": "NATIVE_FILTER",
                "filterType": "filter_select",
                "targets": [{"datasetId": ds_ml_pred.id, "column": {"name": "model_version"}}],
                "defaultDataMask": {"extraFormData": {}, "filterState": {}},
                "controlValues": {
                    "enableEmptyFilter": False,
                    "multiSelect": False,
                    "defaultToFirstItem": False,
                    "searchAllOptions": False,
                    "sortAscending": True,
                },
                "scope": {"rootPath": ["ROOT_ID"], "excluded": model_excluded},
                "chartsInScope": model_charts,
                "tabsInScope": [],
            },
        ]

        meta = {
            "native_filter_configuration": native_filters,
            "chart_configuration": {},
            "global_chart_configuration": {
                "scope": {"rootPath": ["ROOT_ID"], "excluded": []},
                "chartsInScope": all_slice_ids,
            },
            "color_scheme": "supersetColors",
            "timed_refresh_immune_slices": [],
            "show_native_filters": True,
            "expanded_slices": {},
            "refresh_frequency": 60,
            "cross_filters_enabled": True,
        }
        dash.json_metadata = json.dumps(meta)

        db.session.commit()
        print(f"UNIFIED_DASHBOARD_OK id={dash.id} slug={dash.slug} slices={len(dash.slices)}")


if __name__ == "__main__":
    main()
