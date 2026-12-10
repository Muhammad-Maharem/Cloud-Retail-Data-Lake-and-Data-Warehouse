# Local pipeline: Airflow + Kafka + Python + dbt + DuckDB

This folder runs the whole Toy Store pipeline on a laptop, with no cloud cost. It's the version of the project the documentation describes in sections 4.6 and 4.7: Python (pandas and NumPy) cleans and validates the raw files, dbt builds the star schema, and Airflow runs the steps in order and keeps a record of every run.

It loads data two ways. An **initial load** takes the history in one go. After that, **incremental loads** add only what's new. New data reaches us as events on **Kafka**, so this side of the project shows batch and streaming together.

The dbt models are Seif's. I wired them into Airflow and added the data-quality step in front of them, then made them incremental.

```
data/raw/*.csv ──► validate_raw.py ──► data/processed/*.parquet ──► load_to_ods.py ──► DuckDB ods.*
 (6 tables)        pandas + NumPy       + _dq/ (rejects, issues,                           │
                                          reconciliation)                                   ▼
                                                                   dbt staging (views) ──► dbt marts (star schema)
                                                                                            │
                                                     data/curated/*.parquet ◄── export_curated.py
```

## The DAGs

There are two. `toystore_pipeline` does the full or initial load, and `toystore_incremental` keeps it up to date.

`dags/toystore_pipeline.py` has twelve tasks:

| Task | What it does |
|---|---|
| `make_dirty_copy` | `source = raw_dirty`: plants 300 known problems in a copy of the data (see below). `source = initial`: splits off the history before 2015 |
| `validate_raw` | Cleans and checks every table, writes clean Parquet, rejected records and the reconciliation |
| `load_ods` | Loads the clean Parquet and the DQ tables into DuckDB (`ods` and `dq` schemas) |
| `dbt_run_staging` / `dbt_test_staging` | Builds the staging views and tests them, plus the reconciliation test |
| `dbt_snapshot` | SCD Type 2 history of the products (`snapshots/snap_products.yml`) |
| `dbt_run_marts` / `dbt_test_marts` | Loads the seed, builds the star schema, the customer RFM mart and the funnel, A/B and basket marts, and tests them (column tests, unit tests, "every fact key resolves") |
| `source_freshness` | `dbt source freshness`: warns after 12 hours without new rows, fails after 7 days |
| `data_health` | Fails, and sends a Telegram alert, if a row is unexplained or a fact row lost a key |
| `revenue_check` | Sends a Telegram warning (never fails) if the last full day's revenue is more than 3 standard deviations from the 7 days before |
| `export_curated` | Writes the star schema out as Parquet, the curated zone |
| `run_report` | Prints row counts, net revenue and the answer-key score |

Any failed task sends a Telegram message. To get them on your phone, copy `alerts.env.example` to `.local/alerts.env` (git-ignored) and put in your bot token and chat id; without it the alert only goes to the task log.

It has no schedule, because the source files don't change. You trigger it by hand. It always rebuilds from scratch (`dbt --full-refresh`), so running it twice gives the same result.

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

## Initial load, incremental load and Kafka

**Initial load** means loading the history once, everything up to a point in time. **Incremental load** means each later run takes only the rows that arrived since the last one, instead of reloading everything. To know what "since the last one" means, the warehouse keeps a **watermark**: the newest `created_at` loaded per table (`ops.watermark`).

The Maven files are a closed dataset, so we act out the store going live. `scripts/split_initial_incremental.py` cuts the data at 1 January 2015:

| Table | Initial load (before 2015) | Arrives later as events |
|---|---|---|
| website_sessions | 408,673 | 64,198 |
| website_pageviews | 1,012,681 | 175,443 |
| orders | 26,893 | 5,420 |
| order_items | 32,780 | 7,245 |
| order_item_refunds | 1,468 | 263 |
| products | 4 | – |

```
data/stream_source ─► producer.py ─► Kafka topics toystore.<table> ─► consumer.py ─► data/landing/<table>/*.csv
                                                                                              │  every 5 min
                                       toystore_incremental:  incremental_load.py ─► dbt (incremental) ─► curated
```

- **`streaming/producer.py`** puts every row from 2015 on one timeline and sends it as a JSON event, in time order, keyed by the row's id. `--speed 86400` plays one store day per second. It remembers where it stopped (`data/stream_state.json`).
- **`streaming/consumer.py`** runs all the time (consumer group `toystore-landing`). Every 5,000 events or 15 seconds it writes one small CSV per table into `data/landing/`. It commits the Kafka offsets only after the files are on disk, so a crash can resend events but never lose them.
- **`scripts/incremental_load.py`** (task `incremental_load`) runs the same rules as the full load on the new files, with three additions that only matter when data arrives in pieces:
  - An event that's already loaded with the same values is a resend, so it's skipped. If the values differ, it's rejected as DUP_KEY.
  - A child that arrives before its parent (an order item before its order, say) isn't rejected straight away. It waits in `ops.pending_records` and gets another try on the next run. After 3 runs it's rejected as ORPHAN_KEY.
  - Every new row carries `_run_id`, `_source_file` and `_loaded_at`, so a fact row can be traced back to the load and the file it came from.
- **dbt** builds `fact_order_items` incrementally. A normal run adds the new order items, and also rebuilds any older item that just got a refund, so net revenue stays right. `dim_traffic` and `dim_device` only ever append, so a key never changes once it's handed out.

`toystore_incremental` runs every 5 minutes. If there's nothing new, `check_new_data` stops the run and the other tasks show as skipped. It can also run without Kafka, using the classic watermark query against `data/stream_source/`: trigger it with `{"from": "source", "until": "2015-02-01"}`.

![Incremental runs in Airflow: new data, nothing new (skipped), watermark](docs/airflow_incremental_runs.png)

The five topics in Kafka UI after the replay. Each count matches the table above; the extra one in orders, order_items and refunds is the broken event sent with `--bad-events 3`:

![Kafka topics after the replay](docs/kafka_topics.jpg)

### Does the incremental path give the same answer?

That's the test that matters. I loaded the history and then added the rest in pieces, once by watermark in four steps and once through Kafka. I then compared the fact table with a single full load, row by row:

| Check | Full load | Initial + incremental |
|---|---|---|
| Fact rows | 40,025 | 40,025 |
| Net revenue | $1,853,171.06 | $1,853,171.06 |
| Row-by-row comparison (prices, refunds, dates, product, device, traffic source) | – | identical |
| Rows in = loaded + rejected + resends + waiting, every run | 0 unexplained | 0 unexplained |

`tests/stream_test_inmemory.py` runs the Kafka path end to end with an in-memory Kafka (mockafka), so it works without Docker:

1. It sends 100,000 events, then the rest, plus 3 broken ones.
2. The broken events are rejected with the right code: NEG_AMOUNT, BAD_DATE, and ORPHAN_KEY after waiting 3 runs.
3. It then resends 5,000 events that were already loaded. All 5,000 are recognised and skipped, and the fact table doesn't change.

## Dashboard

A Streamlit dashboard (`dashboard/app.py`) reads the DuckDB warehouse (online: the Parquet snapshot in `dashboard/snapshot/`). Neon look by default, with a light theme. Tabs:

- **Overview**: eight KPI cards with sparklines, insights, revenue and orders by month with a moving average and a 3-month forecast, a target gauge
- **Products**, **Channels**, **Customers** (RFM segments), **Time patterns** (with a 30-day forecast), **Compare** (year vs year), **Explorer** (search, open an order, export)
- **Funnel & A/B**: where visitors drop off on the way to an order, the A/B tests with p-values, and which products sell together
- **Ask your data**: a question in English or Arabic becomes one checked, read-only SQL query (Gemini key in the app's secrets; ten ready-made questions work without one)
- **Modeling**: the data's journey and the star schema, animated; hover a table to see its keys and joins
- **Pipeline**: fact rows, load runs, reconciliation, freshness, product history (SCD Type 2), watermark, rejected rows, last loads

It runs as the `dashboard` service in docker-compose at http://localhost:8501, or without Docker: `streamlit run dashboard/app.py`.

![Dashboard, sales tab](docs/local_dashboard_sales.png)

![Dashboard, pipeline tab](docs/local_dashboard_pipeline.png)

## Run it

**One command (Windows, Docker Desktop only):** `.\demo.ps1` unzips the data, starts everything, runs the initial load and opens the dashboard; `.\demo.ps1 -Stream` also sends the 2015 events through Kafka. On Linux or macOS: `make demo`, and `make test` runs the CI checks without Docker.

Step by step: you need the repo cloned. The raw CSVs come from the zip at the repo root:

```bash
cd local
python scripts/get_raw_data.py        # unzips the 6 CSVs into data/raw/
```

**With Docker (recommended):**

```bash
docker compose up -d
```

This starts Kafka, Kafka UI (http://localhost:8081), the consumer, Airflow (http://localhost:8080) and the dashboard (http://localhost:8501). The first start takes a few minutes while the containers install dbt and pandas. Neither UI has a login, so keep them on your own machine.

- **Full load:** trigger `toystore_pipeline`. To test the data-quality rules, use the config `{"source": "raw_dirty"}`.
- **Initial + incremental:**
  1. Trigger `toystore_pipeline` with `{"source": "initial"}`.
  2. Switch on `toystore_incremental`.
  3. Start sending events:

     ```bash
     docker compose run --rm producer --speed 86400              # one store day per second, about 90 seconds in all
     docker compose run --rm producer --limit 20000 --bad-events 3   # a short batch with 3 broken events
     ```

     Watch the topics fill up in Kafka UI. Every 5 minutes the incremental DAG picks up what landed.

**Without Docker:**

```bash
python -m venv .venv && source .venv/bin/activate      # Windows: .venv\Scripts\activate
pip install -r requirements.txt
python scripts/validate_raw.py --source raw
python scripts/load_to_ods.py
cd dbt_project && dbt build --profiles-dir . && cd ..
python scripts/export_curated.py
```

Initial + incremental without Docker or Kafka:

```bash
python scripts/split_initial_incremental.py
python scripts/validate_raw.py --source initial
python scripts/load_to_ods.py --mode initial
cd dbt_project && dbt build --full-refresh --profiles-dir . && cd ..
python scripts/incremental_load.py --from source --until 2015-02-01     # repeat with later dates
cd dbt_project && dbt build --profiles-dir . && cd ..
python tests/stream_test_inmemory.py                                    # the Kafka path, in memory
```

On Windows Airflow needs Docker or WSL. The plain-Python steps above work anywhere.

## Notes

- The DuckDB file lives at `data/warehouse/toystore.duckdb`. Set `DUCKDB_PATH` to move it.
- `data/` is ignored by git, so nothing generated gets committed by accident.
- Seif's original `load_to_ods.py` read the CSVs by file name only, so it worked only from inside `data/raw`. This version builds the full path.
- The rules live in `scripts/dq_rules.py`, so the full load and the incremental load can't drift apart.
- To send events to a Fabric Eventstream instead of the local Kafka, set `KAFKA_BOOTSTRAP`, `KAFKA_SINGLE_TOPIC`, `KAFKA_SASL_USERNAME` and `KAFKA_SASL_PASSWORD` (see `streaming/kafka_config.py`). Keep them in `.env`, which git ignores. In this mode each event goes out in a fixed envelope (`table`, `record_key`, `event_time`, `payload`), because an Eventstream has a single topic. The test run is in section 10 of [`cloud/README.md`](../cloud/README.md).
- Tested for real on Windows with Docker Desktop: Kafka received 252,572 events with none failed, the consumer landed them in 247 files, and the incremental DAG brought the fact table to 40,025 rows and $1,853,171.06, the same as the full load.
- One thing that bit us on Windows: the consumer container runs as root, and Airflow runs as user 50000, so Airflow couldn't move the landing files the consumer had created. The loader now keeps a list of loaded files in `ops.processed_files` and does all its database work in one transaction. Moving the files is only tidying up, and a failed run leaves the ODS untouched.
- Tested with Airflow 3.1.3, dbt-core 1.12 with dbt-duckdb 1.11, DuckDB 2.0, pandas 3.1, confluent-kafka 2.16 and Python 3.12.
