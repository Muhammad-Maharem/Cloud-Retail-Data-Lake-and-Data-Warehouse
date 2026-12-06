# Local pipeline: Airflow + Python + dbt + DuckDB

This folder runs the whole Toy Store pipeline on a laptop, with no cloud cost. It's the version of the project the documentation describes in sections 4.6 and 4.7: Python (pandas and NumPy) cleans and validates the raw files, dbt builds the star schema, and Airflow runs the steps in order and keeps a record of every run.

The dbt models are Seif's. I wired them into Airflow and added the data-quality step in front of them.

```
data/raw/*.csv ──► validate_raw.py ──► data/processed/*.parquet ──► load_to_ods.py ──► DuckDB ods.*
 (6 tables)        pandas + NumPy       + _dq/ (rejects, issues,                           │
                                          reconciliation)                                   ▼
                                                                   dbt staging (views) ──► dbt marts (star schema)
                                                                                            │
                                                     data/curated/*.parquet ◄── export_curated.py
```

## The DAG

`dags/toystore_pipeline.py` has nine tasks:

| Task | What it does |
|---|---|
| `make_dirty_copy` | Only when `source = raw_dirty`: plants 300 known problems in a copy of the data (see below) |
| `validate_raw` | Cleans and checks every table, writes clean Parquet, rejected records and the reconciliation |
| `load_ods` | Loads the clean Parquet and the DQ tables into DuckDB (`ods` and `dq` schemas) |
| `dbt_run_staging` / `dbt_test_staging` | Builds the staging views and tests them, plus the reconciliation test |
| `dbt_run_marts` / `dbt_test_marts` | Builds the star schema and tests it, plus the "every fact key resolves" test |
| `export_curated` | Writes the star schema out as Parquet, the curated zone |
| `run_report` | Prints row counts, net revenue and the answer-key score |

It has no schedule, because the source files don't change. You trigger it by hand.

![Both DAG runs in the Airflow UI](docs/airflow_runs.png)

## Data quality

`scripts/validate_raw.py` works through the rules in the documentation, table by table, parents before children:

- **Fixed and kept:** dates in `dd/mm/yyyy` (DATE_FORMAT), prices with a `$` sign (PRICE_TEXT), yes/no booleans (BOOL_FORMAT), padded or upper-case text (TEXT_FORMAT), exact duplicate rows (DUP_ROW, removed)
- **Rejected:** missing required values (NULL_REQUIRED), unreadable dates or numbers (BAD_DATE, BAD_NUMBER, BAD_BOOL), a second row with the same key (DUP_KEY), negative prices or costs (NEG_AMOUNT), a refund above the item price (REFUND_GT_PRICE), a refund dated before its item (REFUND_BEFORE_ORDER), a key that points nowhere (ORPHAN_KEY), and a row whose parent was rejected (PARENT_REJECTED)

Every rejected row lands in `rejected_records` with its table, file, key, rule code, reason, run id and the original values. Every table also gets a reconciliation line: rows in = rows loaded + rows rejected + duplicates removed. dbt fails the run if any table is off by even one row.

The Maven data is clean, so on its own it doesn't prove much. That's what `scripts/inject_issues.py` is for. It copies the raw files to `data/raw_dirty/`, plants 300 problems across 12 rule codes, and writes the answer key to `injection_manifest.csv`. The validator then has to find every one of them.

### Results

| Run | Rows in | Loaded | Rejected | Duplicates removed | Unexplained | Answer key |
|---|---|---|---|---|---|---|
| `source = raw` | 1,735,068 | 1,735,068 | 0 | 0 | **0** | – |
| `source = raw_dirty` | 1,735,108 | 1,734,825 | 263 | 20 | **0** | **300 / 300 (100%)** |

The dirty run also rejects 63 rows that weren't planted: pageviews and order items whose parent session or order was rejected. Those are reported as PARENT_REJECTED, so they're easy to tell apart from real misses.

On the real data the star schema matches the Fabric build exactly: 40,025 fact rows, 32,313 orders, $1,938,509.75 gross and $1,853,171.06 net revenue. dbt passes 93 of 93 tests.

## Run it

You need the repo cloned. The raw CSVs come from the zip at the repo root:

```bash
cd pipeline
python scripts/get_raw_data.py        # unzips the 6 CSVs into data/raw/
```

**With Docker (recommended):**

```bash
docker compose up
```

Open http://localhost:8080, find `toystore_pipeline` and press Trigger. To test the data-quality rules, trigger it with the config `{"source": "raw_dirty"}`. The first start takes a few minutes while the container installs dbt and pandas. The UI has no login, so keep it on your own machine.

**Without Docker:**

```bash
python -m venv .venv && source .venv/bin/activate      # Windows: .venv\Scripts\activate
pip install -r requirements.txt
python scripts/validate_raw.py --source raw
python scripts/load_to_ods.py
cd dbt_project && dbt build --profiles-dir . && cd ..
python scripts/export_curated.py
```

On Windows Airflow needs Docker or WSL. The plain-Python steps above work anywhere.

## Notes

- The DuckDB file lives at `data/warehouse/toystore.duckdb`. Set `DUCKDB_PATH` to move it.
- `data/` is ignored by git, so nothing generated gets committed by accident.
- Seif's original `load_to_ods.py` read the CSVs by file name only, so it worked only from inside `data/raw`. This version builds the full path.
- Tested with Airflow 3.1.3, dbt-core 1.12 with dbt-duckdb 1.11, DuckDB 2.0, pandas 3.1 and Python 3.12.
