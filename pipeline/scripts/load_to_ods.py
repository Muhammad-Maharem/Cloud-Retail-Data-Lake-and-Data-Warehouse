"""Load the validated Parquet files into the DuckDB ODS layer.

ods.<table>        clean rows from data/processed/<table>.parquet
dq.reconciliation  row counts per table for this run
dq.dq_issues       every issue the validator found (fixed or rejected)
dq.rejected_records  the rejected rows with their rule codes

The database path comes from DUCKDB_PATH (default data/warehouse/toystore.duckdb).
"""
import os
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent.parent
PROCESSED = ROOT / "data" / "processed"
DB_PATH = Path(os.environ.get("DUCKDB_PATH", ROOT / "data" / "warehouse" / "toystore.duckdb"))
TABLES = ["orders", "order_items", "order_item_refunds", "products", "website_sessions", "website_pageviews"]
DQ_TABLES = ["reconciliation", "dq_issues", "rejected_records"]

DB_PATH.parent.mkdir(parents=True, exist_ok=True)
con = duckdb.connect(str(DB_PATH))
con.execute("CREATE SCHEMA IF NOT EXISTS ods")
con.execute("CREATE SCHEMA IF NOT EXISTS dq")

for t in TABLES:
    p = (PROCESSED / f"{t}.parquet").as_posix()
    con.execute(f"CREATE OR REPLACE TABLE ods.{t} AS SELECT * FROM read_parquet('{p}')")
    print(f"ods.{t}: {con.execute(f'SELECT COUNT(*) FROM ods.{t}').fetchone()[0]:,} rows")

for t in DQ_TABLES:
    p = (PROCESSED / "_dq" / f"{t}.parquet").as_posix()
    con.execute(f"CREATE OR REPLACE TABLE dq.{t} AS SELECT * FROM read_parquet('{p}')")
    print(f"dq.{t}: {con.execute(f'SELECT COUNT(*) FROM dq.{t}').fetchone()[0]:,} rows")

con.close()
print("ODS load complete:", DB_PATH)
