"""Tests for dashboard/ask.py: the ready-made questions run, and unsafe SQL never does.

Runs on the warehouse CI just built, on a connection locked the same way the dashboard locks it.
No AI call is made.
"""
import os
import sys
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "dashboard"))
import ask  # noqa: E402

DB = os.environ.get("DUCKDB_PATH", str(ROOT / "data" / "warehouse" / "toystore.duckdb"))

BLOCKED = [
    "DROP TABLE main_dwh.fact_order_items",
    "SELECT 1; DROP TABLE main_dwh.fact_order_items",
    "DELETE FROM main_dwh.fact_order_items",
    "SELECT * FROM read_csv('/etc/passwd')",
    "SELECT * FROM ops.load_log",
    "COPY (SELECT 1) TO '/tmp/x.csv'",
    "ATTACH '/tmp/other.duckdb'",
    "SELECT getenv('HOME')",
    "PRAGMA database_list",
    'SELECT * FROM "ops"."load_log"',
    "SELECT * FROM ops . load_log",
    "SELECT * FROM memory.ops.load_log",
    "SELECT * FROM duckdb_tables()",
]


def main():
    con = duckdb.connect(DB, read_only=True)
    con.execute("SET enable_external_access = false")
    con.execute("SET lock_configuration = true")

    for en, _, sql in ask.PRESETS:
        sql = ask.clean(sql)
        ok, why = ask.validate(sql)
        assert ok, f"preset blocked: {en}: {why}"
        rows = con.sql(ask.limited(sql)).fetchall()
        assert rows, f"preset returned nothing: {en}"
    print(f"{len(ask.PRESETS)} ready-made questions run")

    for sql in BLOCKED:
        ok, why = ask.validate(ask.clean(sql))
        assert not ok, f"should be blocked: {sql}"
    print(f"{len(BLOCKED)} unsafe queries blocked by the checker")

    # and even if one got through, the locked connection refuses files and setting changes
    for sql in ["SELECT * FROM read_csv('/etc/passwd')", "SET enable_external_access = true"]:
        try:
            con.execute(sql)
            raise AssertionError(f"the connection should refuse: {sql}")
        except duckdb.Error:
            pass
    print("locked connection refuses file reads and setting changes")

    # the model's answer is cleaned of fences and comments before the check
    assert ask.clean("```sql\nSELECT 1 -- note\n;```") == "SELECT 1"
    assert ask.clean("SELECT '-- not a comment' AS s -- real comment") == "SELECT '-- not a comment' AS s"
    ok, why = ask.validate(ask.clean("SELECT * FROM main_dwh.dim_product WHERE product_name = 'gift set'"))
    assert ok, f"valid string literal query blocked: {why}"


if __name__ == "__main__":
    main()
