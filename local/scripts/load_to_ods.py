"""Full load (or initial load) of the validated Parquet files into the DuckDB ODS layer.

ods.<table>          clean rows from data/processed/<table>.parquet, plus three lineage
                     columns: _run_id, _source_file, _loaded_at
dq.reconciliation    row counts per table for this run
dq.dq_issues         every issue the validator found (fixed or rejected)
dq.rejected_records  the rejected rows with their rule codes
ops.watermark        per table: the newest created_at loaded so far; the incremental
                     load starts from here
ops.load_log         one row per table per run (full, initial or incremental)

Everything is replaced, so running it twice gives the same result.
The database path comes from DUCKDB_PATH (default data/warehouse/toystore.duckdb).

Usage: python scripts/load_to_ods.py [--mode full|initial]
"""
import argparse
import json
import os
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent.parent
PROCESSED = ROOT / "data" / "processed"
DB_PATH = Path(os.environ.get("DUCKDB_PATH", ROOT / "data" / "warehouse" / "toystore.duckdb"))
TABLES = ["orders", "order_items", "order_item_refunds", "products", "website_sessions", "website_pageviews"]
DQ_TABLES = ["reconciliation", "dq_issues", "rejected_records"]


def fix_null_columns(con, table):
    """An empty Parquet file has columns of type NULL; make them VARCHAR so later runs can append."""
    for col, typ in [(r[0], r[1]) for r in con.execute(f"DESCRIBE {table}").fetchall()]:
        if typ.strip('"') == "NULL":
            con.execute(f'ALTER TABLE {table} ALTER COLUMN "{col}" TYPE VARCHAR')


def _sql_str(val):
    return "'" + str(val).replace("'", "''") + "'"


def main(mode):
    summary = json.loads((PROCESSED / "_dq" / "dq_summary.json").read_text())
    run_id = summary["run_id"]
    run_id_sql = _sql_str(run_id)
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(DB_PATH))
    for s in ("ods", "dq", "ops"):
        con.execute(f"CREATE SCHEMA IF NOT EXISTS {s}")

    for t in TABLES:
        p = _sql_str((PROCESSED / f"{t}.parquet").as_posix())
        con.execute(f"""CREATE OR REPLACE TABLE ods.{t} AS
                        SELECT *, {run_id_sql} AS _run_id, '{t}.csv' AS _source_file,
                               (current_timestamp AT TIME ZONE 'UTC') AS _loaded_at
                        FROM read_parquet({p})""")
        print(f"ods.{t}: {con.execute(f'SELECT COUNT(*) FROM ods.{t}').fetchone()[0]:,} rows")

    for t in DQ_TABLES:
        p = _sql_str((PROCESSED / "_dq" / f"{t}.parquet").as_posix())
        con.execute(f"CREATE OR REPLACE TABLE dq.{t} AS SELECT * FROM read_parquet({p})")
        fix_null_columns(con, f"dq.{t}")
        print(f"dq.{t}: {con.execute(f'SELECT COUNT(*) FROM dq.{t}').fetchone()[0]:,} rows")

    # a full or initial load starts the history again
    con.execute("CREATE OR REPLACE TABLE ops.pending_records (table_name VARCHAR, source_file VARCHAR, "
                "first_run_id VARCHAR, attempts INTEGER, raw_record VARCHAR)")
    con.execute("CREATE OR REPLACE TABLE ops.load_log (run_id VARCHAR, load_type VARCHAR, table_name VARCHAR, "
                "files INTEGER, rows_in BIGINT, rows_loaded BIGINT, rows_rejected BIGINT, "
                "rows_already_loaded BIGINT, rows_pending BIGINT, watermark_after TIMESTAMP, logged_at TIMESTAMP)")
    con.execute("CREATE OR REPLACE TABLE ops.watermark AS "
                + " UNION ALL ".join(f"SELECT '{t}' AS table_name, max(created_at)::TIMESTAMP AS last_created_at, "
                                     f"{run_id_sql} AS last_run_id FROM ods.{t}" for t in TABLES))
    con.execute("""INSERT INTO ops.load_log
                   SELECT r.run_id, ?, r.table_name, 1, r.rows_in, r.rows_loaded, r.rows_rejected,
                          r.rows_duplicate_removed, 0, w.last_created_at, (current_timestamp AT TIME ZONE 'UTC')
                   FROM dq.reconciliation r JOIN ops.watermark w USING (table_name)""", [mode])
    print(con.sql("SELECT * FROM ops.watermark ORDER BY table_name"))
    con.close()
    print(f"{mode} load complete:", DB_PATH)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", default="full", choices=["full", "initial"])
    main(ap.parse_args().mode)
