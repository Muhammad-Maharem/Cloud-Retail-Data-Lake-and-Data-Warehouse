"""SCD Type 2 test for the product snapshot (dbt_project/snapshots/snap_products.yml).

Renames a product in the ODS, runs `dbt snapshot`, and checks that:
  - the old version is closed (dbt_valid_to is set) and keeps the old name
  - a new current version carries the new name
  - the other products are untouched
Then it puts the name back and checks that a third version appears.

Run it after a load and `dbt build` (CI does this). It changes the warehouse it points at,
so use it on a test database, not on the one your dashboard reads.
"""
import os
import subprocess
import sys
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent.parent
DB = os.environ.get("DUCKDB_PATH", str(ROOT / "data" / "warehouse" / "toystore.duckdb"))
DBT_DIR = ROOT / "dbt_project"
PRODUCT = 1


def snapshot():
    subprocess.run(["dbt", "snapshot", "--select", "snap_products"], cwd=DBT_DIR, check=True,
                   env={**os.environ, "DBT_PROFILES_DIR": str(DBT_DIR)}, stdout=subprocess.DEVNULL)


def rename(name):
    with duckdb.connect(DB) as con:
        con.execute("UPDATE ods.products SET product_name = ? WHERE product_id = ?", [name, PRODUCT])


def versions(product_id):
    with duckdb.connect(DB, read_only=True) as con:
        return con.execute("""SELECT product_name, dbt_valid_to IS NULL AS current
                              FROM main_snapshots.snap_products WHERE product_id = ?
                              ORDER BY dbt_valid_from""", [product_id]).fetchall()


def main():
    snapshot()  # make sure the snapshot exists and is up to date
    before = versions(PRODUCT)
    others_before = {p: versions(p) for p in (2, 3, 4)}
    assert before and before[-1][1], "the product should have one current version before the test"
    original = before[-1][0]

    rename(original + " (2026 edition)")
    try:
        snapshot()
        after = versions(PRODUCT)
        assert len(after) == len(before) + 1, f"expected a new version, got {after}"
        assert after[-2] == (original, False), f"old version should be closed with the old name: {after[-2]}"
        assert after[-1] == (original + " (2026 edition)", True), f"new version should be current: {after[-1]}"
        assert {p: versions(p) for p in (2, 3, 4)} == others_before, "other products must not change"
    finally:
        rename(original)  # back to the real name: a third version, current again
    snapshot()
    final = versions(PRODUCT)
    assert len(final) == len(before) + 2 and final[-1] == (original, True), final
    print(f"SCD2 ok: product {PRODUCT} has {len(final)} versions:")
    for name, current in final:
        print(f"  {'current' if current else 'closed '}  {name}")


if __name__ == "__main__":
    try:
        main()
    except AssertionError as e:
        print("SCD2 test failed:", e)
        sys.exit(1)
