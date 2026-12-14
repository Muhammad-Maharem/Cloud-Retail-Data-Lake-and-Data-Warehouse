"""Copy the tables the dashboard reads into small Parquet files, so it can run online.

Streamlit Community Cloud has no access to data/warehouse/toystore.duckdb (git ignores it),
so this writes the few tables and columns the dashboard needs to dashboard/snapshot/.
Run it after a load whenever the online dashboard should show newer numbers:

    python scripts/export_dashboard_snapshot.py
"""
import json
import os
from datetime import datetime, timezone
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent.parent
DB_PATH = Path(os.environ.get("DUCKDB_PATH", ROOT / "data" / "warehouse" / "toystore.duckdb"))
OUT = ROOT / "dashboard" / "snapshot"
OUT.mkdir(parents=True, exist_ok=True)

# schema.table -> the select that feeds it (only what the dashboard uses)
TABLES = {
    "main_dwh.fact_order_items": "SELECT order_date_key, order_time_key, product_key, device_key, traffic_key, order_id, "
                                 "price_usd, refund_amount_usd, net_revenue_usd, gross_margin_usd, _run_id "
                                 "FROM main_dwh.fact_order_items",
    "main_dwh.dim_date": "SELECT date_key, date_day, year FROM main_dwh.dim_date",
    "main_dwh.dim_product": "SELECT product_key, product_name FROM main_dwh.dim_product",
    "main_dwh.dim_device": "SELECT device_key, device_type FROM main_dwh.dim_device",
    "ods.website_sessions": "SELECT website_session_id, created_at, utm_source, http_referer FROM ods.website_sessions",
    "ods.orders": "SELECT order_id, website_session_id, price_usd FROM ods.orders",
    "ops.load_log": "SELECT * FROM ops.load_log",
    "ops.watermark": "SELECT * FROM ops.watermark",
    "dq.reconciliation": "SELECT * FROM dq.reconciliation",
    "dq.rejected_records": "SELECT table_name, rule_code FROM dq.rejected_records",
    "main_dwh.mart_customer_rfm": "SELECT user_id, first_order_date, last_order_date, orders, items, net_revenue_usd, "
                                  "avg_order_value_usd, recency_days, tenure_days, r_score, f_score, m_score, is_repeat, "
                                  "segment, first_product FROM main_dwh.mart_customer_rfm",
    "main_snapshots.snap_products": "SELECT product_id, product_name, dbt_valid_from, dbt_valid_to "
                                    "FROM main_snapshots.snap_products",
    "main_dwh.mart_funnel": "SELECT * FROM main_dwh.mart_funnel",
    "main_dwh.mart_ab_tests": "SELECT * FROM main_dwh.mart_ab_tests",
    "main_dwh.mart_product_pairs": "SELECT * FROM main_dwh.mart_product_pairs",
}

con = duckdb.connect(str(DB_PATH), read_only=True)
for name, sql in TABLES.items():
    out = (OUT / f"{name}.parquet").as_posix().replace("'", "''")
    con.execute(f"COPY ({sql}) TO '{out}' (FORMAT PARQUET, COMPRESSION ZSTD)")
    print(f"{name:28s} {con.execute(f'SELECT COUNT(*) FROM ({sql})').fetchone()[0]:>9,} rows")
con.close()
(OUT / "snapshot.json").write_text(json.dumps({"taken_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")}))
print(f"snapshot written to {OUT}")
