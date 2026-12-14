"""Write the dbt star schema out as Parquet, the curated zone of the lake.

Reads the dwh schema that dbt builds in DuckDB and writes one Parquet file per
table to data/curated/. These are the files that go to the curated container
in ADLS Gen2.
"""
import os
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent.parent
DB_PATH = Path(os.environ.get("DUCKDB_PATH", ROOT / "data" / "warehouse" / "toystore.duckdb"))
CURATED = ROOT / "data" / "curated"
CURATED.mkdir(parents=True, exist_ok=True)

con = duckdb.connect(str(DB_PATH), read_only=True)
schema = con.execute("""select schema_name from information_schema.schemata
                        where schema_name like '%dwh' order by length(schema_name) limit 1""").fetchone()[0]
tables = [r[0] for r in con.execute(
    "select table_name from information_schema.tables where table_schema = ? order by 1", [schema]).fetchall()]
for t in tables:
    out = (CURATED / f"{t}.parquet").as_posix().replace("'", "''")
    con.execute(f"COPY {schema}.{t} TO '{out}' (FORMAT PARQUET)")
    print(f"{schema}.{t} -> data/curated/{t}.parquet ({con.execute(f'select count(*) from {schema}.{t}').fetchone()[0]:,} rows)")
con.close()
