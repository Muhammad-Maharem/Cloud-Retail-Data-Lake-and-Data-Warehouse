# Cloud Retail Data Lake & Data Warehouse: Project Documentation

Dec 8, 2026 · @adel

## 1. Overview

We built one retail data platform twice, once on Microsoft Fabric and Azure and once on open-source tools in Docker, and both produce the same answer: 40,025 order items and \$1,853,171.06 net revenue.

DEPI graduation project, Data Engineering track. Team: Seif, Mohamed, Nourhan, Kerlos, Mohamed, Adel.

### The business

Maven Fuzzy Factory is an online toy store. It launched in March 2012 with one product and sold four by 2015. Most of its traffic comes from paid search on Google and Bing.

### Problem statement

The store's data sits in six CSV exports with no quality checks and no way to load only what is new. Every business question means joining sessions, orders, items and refunds by hand, and the answers can't be trusted. Management can't tell which channels pay off, whether conversion is improving, or what a session is worth.

### Solution

A data platform that ingests the raw files and live events, checks every row, models the data as a star schema and serves it to dashboards and SQL users. We built it in the cloud (Fabric lakehouses, Dataflow Gen2, a Fabric Warehouse, Power BI, ADLS Gen2, an Eventstream) and locally (Airflow, Kafka, Python data-quality checks, dbt on DuckDB, Streamlit). The two builds agreeing to the cent is our main proof that the business logic is right.

### Business questions

| \#  | Question                                    | Measure                                                      |
|-----|---------------------------------------------|--------------------------------------------------------------|
| Q1  | How are traffic and orders growing?         | sessions, orders, gross and net revenue by month and quarter |
| Q2  | Is conversion improving?                    | orders ÷ sessions per quarter (6.83% overall)                |
| Q3  | Which channels and campaigns bring revenue? | revenue by source, campaign and device                       |
| Q4  | What is an order and a session worth?       | average order value (\$59.99), revenue per session           |

## 2. Data source

The source is the Maven Fuzzy Factory e-commerce dataset: six tables, about 1.73 million rows, March 2012 to March 2015, kept in the repo as Toy Store E-Commerce Database.zip.

For the initial and incremental loads we split it at 1 January 2015: everything before is the initial load, the rest is replayed as new data and live events.

| Table              | Total rows | Initial load (before 2015) | Streamed (2015) |
|--------------------|------------|----------------------------|-----------------|
| website_sessions   | 472,871    | 408,673                    | 64,198          |
| website_pageviews  | 1,188,124  | 1,012,681                  | 175,443         |
| orders             | 32,313     | 26,893                     | 5,420           |
| order_items        | 40,025     | 32,780                     | 7,245           |
| order_item_refunds | 1,731      | 1,468                      | 263             |
| products           | 4          | 4                          | 0               |

## 3. Architecture and system design

Both builds share the same seven layers; only the tool in each layer changes, so the design moves between platforms without touching the logic.

![Architecture: cloud and local builds](images/architecture.png)

architecture · cloud and local builds, five stages each

The cloud validates after modeling (against the team's model); the local build validates every row before it reaches the model.

| Layer         | Job                                | Cloud                                                            | Local                                                       |
|---------------|------------------------------------|------------------------------------------------------------------|-------------------------------------------------------------|
| Ingestion     | bring raw data in, batch and live  | notebook nb_pl_ingest · Eventstream es_toystore_events           | Python loaders · Kafka producer and consumer                |
| Storage       | keep raw, cleaned and modeled data | OneLake lakehouses lh_raw, lh_modeled · ADLS Gen2 adelstorge10rg | Parquet files · DuckDB file                                 |
| Quality       | reject or quarantine bad rows      | nb_pl_validate against the team's model                          | 15 rule codes · dq tables · reconciliation                  |
| Processing    | clean, conform, model              | Dataflow Gen2 bronze → silver → gold → final gold                | dbt staging views and marts                                 |
| Serving       | answer the four questions          | Fabric Warehouse wh_toystore + 4 views · Power BI on Direct Lake | Streamlit dashboard                                         |
| Orchestration | run it all in order and on time    | Fabric pipeline pl_toystore_end_to_end                           | Airflow DAGs toystore_pipeline, toystore_incremental        |
| Monitoring    | see runs, failures and counts      | Fabric Monitoring hub                                            | Airflow UI · Kafka UI · ops tables · dashboard pipeline tab |

## 4. Cloud build (Microsoft Fabric + Azure)

Everything runs in the Fabric workspace toy-store-project on an F2 capacity (adelcap, Spain Central) paid from an Azure for Students subscription. The capacity bills by the hour, so we pause it after every session.

| Item                                   | Type            | What it does                                                                                     |
|----------------------------------------|-----------------|--------------------------------------------------------------------------------------------------|
| lh_raw                                 | Lakehouse       | raw files and the medallion tables; stream_events for live events                                |
| lh_modeled                             | Lakehouse       | the team's model built from the Excel workbooks, used as the answer key                          |
| nb_pl_ingest                           | Notebook        | loads the six CSVs into lh_raw                                                                   |
| bronze, silver, Gold, final gold layer | Dataflow Gen2   | the medallion steps: type fixes, cleaning, conformed dimensions, the star schema                 |
| nb_pl_validate                         | Notebook        | compares our gold tables with lh_modeled                                                         |
| nb_03_adls_zones                       | Notebook        | copies data into ADLS Gen2 adelstorge10rg: raw (CSV), processed (Parquet), curated (star schema) |
| nb_04_warehouse_load                   | Notebook        | builds the star schema and four views in wh_toystore with T-SQL                                  |
| toystore_sales_model                   | Semantic model  | Direct Lake model over the gold tables                                                           |
| toystore_sales_dashboard               | Power BI report | the sales dashboard                                                                              |
| pl_toystore_end_to_end                 | Data pipeline   | runs everything above in order                                                                   |
| es_toystore_events                     | Eventstream     | Kafka-compatible custom endpoint → lh_raw.stream_events                                          |

### The pipeline

pl_toystore_end_to_end has eight activities, each running only if the one before succeeded: ingest → bronze → silver → gold → final gold → validate against the model → ADLS zones → warehouse load. The first full run took 19 minutes with every activity green. The instructor's version ran the four dataflows only; ours runs the whole project from raw files to the warehouse.

The pipeline notebooks are separate copies of the exploration notebook because Fabric does not allow %pip inside a pipeline run.

### The Eventstream

The same producer that feeds local Kafka sends to es_toystore_events by changing only its connection settings (SASL_SSL, the endpoint's connection string kept in a git-ignored env file). An Eventstream has one topic, so each event carries an envelope: table, record_key, event_time, payload. The test run sent 22,659 events for the first week of 2015 and all of them landed, with per-table counts matching the source plus three deliberately broken events.

### The warehouse

wh_toystore holds the same star schema plus one SQL view per business question. Its totals match the Power BI dashboard and the local build. The SQL is in cloud/warehouse/.

## 5. Local build (Docker)

The local build runs from one docker-compose.yaml in local/ and needs only Docker Desktop. The compose project keeps the name pipeline, so containers and the Kafka volume survive the folder rename.

| Service                           | What it does                                                                                           | Address                          |
|-----------------------------------|--------------------------------------------------------------------------------------------------------|----------------------------------|
| kafka (apache/kafka 3.9.1, KRaft) | message broker, data kept in the kafka-data volume                                                     | kafka:9092                       |
| kafka-init                        | creates five topics, three partitions each                                                             | one-off                          |
| kafka-ui                          | GUI for topics, messages and consumer lag                                                              | localhost:8081                   |
| consumer                          | group toystore-landing; writes batches to data/landing, commits offsets only after the file is written | background                       |
| producer                          | replays the 2015 rows as events; run on demand                                                         | docker compose run --rm producer |
| airflow (3.1.3)                   | runs both DAGs                                                                                         | localhost:8080                   |
| dashboard                         | Streamlit + Plotly on the DuckDB file, read-only                                                       | localhost:8501                   |

### Airflow DAGs

- toystore_pipeline: the full or initial load. Config {"source": "raw"}, "raw_dirty" (with planted errors) or "initial" (data before 2015). Tasks: prepare source → validate_raw → load_ods → dbt staging run and tests → dbt snapshot (product history) → dbt marts run and tests → source_freshness → data_health → export_curated → run_report.

- toystore_incremental: every 5 minutes, one run at a time. Tasks: check_new_data (short-circuits when nothing landed) → incremental_load → dbt_snapshot → dbt_run → dbt_test → source_freshness → data_health → export_curated → run_report.

- Both DAGs send a Telegram message when any task fails (on_failure_callback), and data_health fails, with an alert, if dq.reconciliation shows a row nobody can explain or a fact row has lost a dimension key. The bot token and chat id live in the git-ignored local/.local/alerts.env; without them the alert is only written to the task log.

### Kafka topics

One topic per source table: toystore.website_sessions, toystore.website_pageviews, toystore.orders, toystore.order_items, toystore.order_item_refunds. Messages are keyed by record id, so one record always lands in the same partition, in order. The full replay sent 252,572 events with no failures.

### dbt + DuckDB

The dbt project has six staging models (views over the ODS tables), six marts (fact_order_items and five dimensions), the customer-value mart mart_customer_rfm, three analysis marts (mart_funnel, mart_ab_tests, mart_product_pairs), the seed ab_tests and the snapshot snap_products. The warehouse is a single DuckDB file, data/warehouse/toystore.duckdb, schema main_dwh.

- **Source freshness:** the ODS tables carry _loaded_at, so `dbt source freshness` warns after 12 hours without new rows and fails after 7 days (refunds only warn; products are not watched).

- **SCD Type 2:** snap_products keeps every version of a product's name with dbt_valid_from and dbt_valid_to (check strategy on product_name). tests/scd2_products_test.py renames a product, checks the old version is closed and the new one is current, then renames it back.

- **Customer value (RFM):** mart_customer_rfm has one row per customer (31,696): recency, frequency and net revenue, each scored 1 to 5, and a segment (Champions, Loyal, Promising big spenders, New customers, Needs attention, Big spenders at risk, Hibernating). Its orders and revenue add up exactly to the fact table (32,313 orders, $1,853,171.06); 1.9% of customers bought more than once.

- **Funnel:** mart_funnel follows every session page by page (landing page → /products → a product → /cart → /shipping → billing → order) and counts sessions per day, traffic source, device and landing page. Of 472,871 sessions, 55% reach /products, 45% of those who open a product add it to the cart, and 6.83% end in an order; a test checks every order appears once.

- **A/B tests:** the seed ab_tests lists the three page tests the shop ran (pages, dates, traffic); mart_ab_tests counts sessions, bounces and orders per version. The dashboard runs a two-proportion z-test: /billing-2 lifted billing conversion from 45.1% to 62.1% (p < 0.0001); /lander-1 cut the bounce rate from 58.6% to 53.0% (p = 0.0001) but its conversion gain could still be luck (p = 0.14).

- **Market basket:** mart_product_pairs gives support, confidence and lift for every product pair, counted on orders since September 2013, when an order could first hold several products. 63% of orders with the Hudson River Mini bear also have Mr. Fuzzy.

- **Unit tests:** dbt unit tests run fixed input rows through fact_order_items (net revenue = price − refunds), mart_funnel and mart_product_pairs and compare the output with hand-worked answers.

- **dbt docs site:** CI builds the documentation (every model, column, test and the lineage graph) and publishes it to the gh-pages branch of the repository.

## 6. Data flow: initial, incremental and streaming loads

Initial load plus every incremental run equals the full load row for row: 40,025 fact rows and \$1,853,171.06, checked on the developer laptop and again in CI.

### How a row travels (local)

1.  **Initial load.** split_initial_incremental.py puts rows before 1 January 2015 in data/initial and the rest in data/stream_source. toystore_pipeline with {"source": "initial"} validates them, loads the ODS and runs dbt with --full-refresh. About 3 minutes.

2.  **Events.** The producer sends the 2015 rows to the five Kafka topics in time order. It remembers its position in data/stream_state.json.

3.  **Landing.** The consumer batches messages into files in data/landing and commits the Kafka offset only after the file is safely written.

4.  **Incremental load.** Every 5 minutes check_new_data looks for files. If there are none, the run stops in about 2 seconds. If there are, incremental_load.py validates the new rows and loads them in one transaction, then dbt updates the fact table. A run with new data takes about 15 seconds.

### Safeguards in the incremental load

| Safeguard                            | Where                                      | What it prevents                                                                                             |
|--------------------------------------|--------------------------------------------|--------------------------------------------------------------------------------------------------------------|
| Watermark per table                  | ops.watermark                              | reloading rows older than the last load                                                                      |
| File registry                        | ops.processed_files                        | reading the same landing file twice                                                                          |
| Late-arriving parents                | ops.pending_records                        | dropping an item that arrives before its order; it waits up to 3 runs, then is rejected as ORPHAN_KEY        |
| Replay detection                     | key + value comparison                     | double counting: same key and same values are skipped, same key with different values is rejected as DUP_KEY |
| One transaction per run              | the loader                                 | partial data after a crash                                                                                   |
| Lineage columns                      | \_run_id, \_source_file, \_loaded_at (UTC) | not knowing which run and file a row came from                                                               |
| delete+insert merge on order_item_id | fact_order_items                           | duplicates when an old item gets a late refund; the item is rebuilt                                          |
| Append-only surrogate keys           | dim_traffic, dim_device                    | keys changing under existing facts                                                                           |

### Cloud

In the cloud the pipeline runs the full load end to end, and the Eventstream lands live events in lh_raw.stream_events.

## 7. Data modeling

The model is a star schema with one fact at the grain of one order item and five dimensions, because every business question is a measure sliced by time, channel, device or product.

### Conceptual model

The business entities and how they relate, with no keys or types:

- A **visitor** starts **sessions**; each session comes from a channel and a device.

- A session has one or more **pageviews**.

- A session may place one **order**.

- An order contains one or more **order items**; each item is one **product**.

- An order item may receive one **refund**.

The thing we measure is the order item: what was sold, for how much, through which channel, and whether it came back.

### Logical model

| Table            | Role                         | Key           | Attributes                                                                                                                                                                                                                                                               |
|------------------|------------------------------|---------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| fact_order_items | fact, one row per order item | order_item_id | FKs order_date_key, order_time_key, product_key, device_key, traffic_key; degenerate order_id, website_session_id, user_id, is_primary_item; measures items_qty, price_usd, cogs_usd, gross_margin_usd, refund_amount_usd, net_revenue_usd, net_profit_after_refunds_usd |
| dim_date         | dimension                    | date_key      | date, year, quarter, month, month name, day of month, day of week, day name, is_weekend                                                                                                                                                                                  |
| dim_time         | dimension                    | time_key      | hour, minute, time label, day part (Morning, Afternoon, Evening, Night)                                                                                                                                                                                                  |
| dim_product      | dimension                    | product_key   | product id, product name, launch date                                                                                                                                                                                                                                    |
| dim_traffic      | dimension                    | traffic_key   | utm source, utm campaign, utm content, http referer                                                                                                                                                                                                                      |
| dim_device       | dimension                    | device_key    | device type                                                                                                                                                                                                                                                              |

Sessions and pageviews feed the dimensions and the conversion measure; refunds are folded into the fact as refund and net amounts.

### Physical model

| Table            | Rows   | Key type                     | Built by dbt as                             |
|------------------|--------|------------------------------|---------------------------------------------|
| fact_order_items | 40,025 | order_item_id BIGINT         | incremental, delete+insert on order_item_id |
| dim_date         | 1,092  | date_key INTEGER, yyyymmdd   | table                                       |
| dim_time         | 1,440  | time_key INTEGER, hhmm       | table, one row per minute                   |
| dim_product      | 4      | product_key BIGINT           | table                                       |
| dim_traffic      | 9      | traffic_key BIGINT surrogate | incremental, append-only                    |
| dim_device       | 2      | device_key BIGINT surrogate  | incremental, append-only                    |

Money is stored as DECIMAL(12,2) (sums as DECIMAL(38,2)), never float, so totals match to the cent. Locally the tables live in DuckDB schema main_dwh; in the cloud, as Delta tables in the lakehouse and in the Fabric Warehouse wh_toystore.

## 8. Data quality and reconciliation

Fifteen rules check every row before it reaches the model: five fix a row and log the fix, ten reject the row with its rule code. In the regression test all 300 planted problems were caught.

| Code                | Action | Rule                                                 |
|---------------------|--------|------------------------------------------------------|
| DUP_ROW             | fix    | exact duplicate row removed                          |
| DATE_FORMAT         | fix    | dd/mm/yyyy dates converted to ISO                    |
| PRICE_TEXT          | fix    | currency symbols and commas stripped from money      |
| BOOL_FORMAT         | fix    | true/false/yes/no converted to 0/1                   |
| TEXT_FORMAT         | fix    | text trimmed and lower-cased                         |
| BAD_DATE            | reject | not a valid timestamp                                |
| BAD_NUMBER          | reject | money or id is not a number                          |
| BAD_BOOL            | reject | flag is not a boolean                                |
| NULL_REQUIRED       | reject | a required column is empty                           |
| DUP_KEY             | reject | same key, different values                           |
| NEG_AMOUNT          | reject | negative price, cost or amount                       |
| ORPHAN_KEY          | reject | foreign key not found in the parent table            |
| PARENT_REJECTED     | reject | foreign key points to a parent row that was rejected |
| REFUND_GT_PRICE     | reject | refund above the item price                          |
| REFUND_BEFORE_ORDER | reject | refund dated before the order item                   |

### How we prove the rules work

inject_issues.py copies the raw data to data/raw_dirty and plants 20 problems of each kind, 300 in all, listing each one in a manifest. validate_raw.py --source raw_dirty must find every one of them, or it exits with an error. Result: 300 of 300 detected.

### Reconciliation

For every table and every run: source rows = loaded + rejected + pending. Any difference that no rule explains is written to dq.reconciliation and fails the dbt test assert_reconciliation_balanced. Result: 0 unexplained differences, and 0 fact rows with an unmatched key (assert_fact_keys_resolve).

## 9. Dashboards

Two dashboards show the same numbers: Power BI in the cloud and Streamlit locally. Each visual is the simplest chart that answers its question.

### Power BI: toystore_sales_dashboard

Built on the Direct Lake semantic model toystore_sales_model, so it reads the gold Delta tables directly with no import. It shows net revenue \$1,853,171, total orders 32,313, gross margin \$1,216,140, average order value \$59.99 and refund rate 4.4%, then net revenue by month, by device, by product and by channel, with a year slicer.

### Streamlit: local/dashboard/app.py

Online at toystore-depi.streamlit.app (sign-in required). It reads the warehouse directly on the laptop, and a Parquet snapshot of it (`local/dashboard/snapshot/`) online.

- **Overview:** eight KPI cards with monthly sparklines, auto-written insights, monthly revenue and orders with a 3-month moving average and a 3-month forecast, a revenue target gauge, and a channel → product sunburst.

- **Products, Channels, Time patterns:** product share and refunds, products bought together, the session → order funnel, conversion by channel and source, a weekday × hour heatmap with a daily calendar, and a 30-day revenue forecast (same weekday a year earlier grown by recent growth, averaged with the recent weekday average; 9.7% average error of the 30-day total over twelve backtests).

- **Funnel & A/B:** the page-by-page funnel with the biggest drop, desktop against mobile at each step, landing-page bounce and conversion, each A/B test with its p-value and 95% range, and the market basket rules.

- **Compare and Explorer:** two years side by side on the same days; search order items, open one order, export CSV.

- **Modeling:** an animated diagram of the layers (raw → Kafka → ODS → staging → marts) and the star schema; hovering a table highlights its keys and joins.

- **Customers:** customers, repeat rate, revenue per customer, RFM segments by count and revenue, a recency × money grid, repeat rate by first product, and the top customers.

- **Ask your data:** a question in English or Arabic becomes one SQL query (Google Gemini, key kept in the app's secrets). The SQL is checked before it runs: one SELECT only, known tables only, no file or write keywords, at most 1,000 rows, on a DuckDB connection with file access off and settings locked. Ten ready-made questions work without any key.

- **Pipeline:** fact rows, load runs, unexplained differences (0) and missing keys (0), where every incoming row went, freshness per table, the product history (SCD Type 2), the watermark per table, rejected rows by rule and the last 10 loads, all read from the ops and dq tables.

### Why each element

| Element                           | Answers                       | Why this form                                                         |
|-----------------------------------|-------------------------------|-----------------------------------------------------------------------|
| KPI cards                         | where do we stand overall?    | five numbers read in two seconds                                      |
| Line: revenue by month            | Q1 growth                     | time runs left to right; a line shows the trend and seasonal peaks    |
| Gross and net on one line chart   | what do refunds cost?         | the gap between the two lines is the refund money                     |
| Bars: conversion by quarter       | Q2 conversion                 | compares a rate period by period from a zero baseline                 |
| Horizontal bars: channel, product | Q3 channels, best sellers     | long names fit; sorted biggest first, so the ranking is instant       |
| Donut: device (Power BI)          | desktop vs mobile share       | only two parts of one whole, so it stays readable                     |
| Year slicer, one accent colour    | focus on a period             | teal for the main series, grey for the comparison, nothing decorative |
| Pipeline tab (Streamlit)          | can we trust today's numbers? | the zeros at the top must stay zero; anything else needs a look       |

We avoided pies with many slices, 3D charts and dual axes, because each makes comparison harder.

## 10. Tool choices

In the cloud we chose managed, integrated services; locally, free open-source tools that speak the same protocols (Kafka, SQL, Parquet), so code moves between the two.

| Tool               | Why we chose it                                                                       | Instead of                                             |
|--------------------|---------------------------------------------------------------------------------------|--------------------------------------------------------|
| Microsoft Fabric   | lakehouse, dataflows, warehouse, Power BI and streaming in one workspace and one bill | wiring Data Factory, Synapse and Event Hubs separately |
| Dataflow Gen2      | low-code medallion steps the whole team can read and edit                             | Spark notebooks for every step                         |
| ADLS Gen2          | an open data lake, organised in zones, that any tool can read                         | keeping files only inside Fabric                       |
| Fabric Warehouse   | T-SQL access for analysts, one view per business question                             | querying lakehouse files directly                      |
| Eventstream        | managed streaming with a Kafka-compatible endpoint, so our producer works unchanged   | Event Hubs plus custom ingestion code                  |
| Airflow            | schedules, retries, short-circuits and a UI that shows every run                      | cron jobs and scripts                                  |
| Kafka              | the standard for event streams; same protocol as the Eventstream                      | polling a folder for files                             |
| Kafka UI           | a GUI to see topics, messages and consumer lag                                        | command-line tools only                                |
| pandas + NumPy     | quick, testable row-level validation in Python                                        | SQL-only checks that are hard to unit test             |
| dbt + DuckDB       | SQL models with tests and incremental builds; a fast warehouse in one file            | a Postgres server to run and tune                      |
| Streamlit + Plotly | a Python dashboard on the same DuckDB file, in one container                          | a paid BI tool for the local build                     |
| GitHub Actions     | tests every push in a clean environment, free for this repo                           | running tests by hand                                  |
| Terraform          | the Azure resources as reviewable code, checked in CI                                 | clicking resources together in the portal              |
| dbt snapshots      | SCD Type 2 history with two lines of config                                           | hand-written history tables                            |
| Telegram alerts    | free, instant, on the phone; standard library only                                    | watching the Airflow UI                                |
| Google Gemini      | free API key; turns a question into SQL that we check                                 | a paid model or no natural-language access             |

## 11. Testing, CI and results

Three independent implementations give the same totals, and GitHub Actions re-proves the local ones on every push.

### Results

| Check                           | Fabric dataflows + Power BI | Fabric Warehouse | Local dbt + DuckDB |
|---------------------------------|-----------------------------|------------------|--------------------|
| Fact rows (order items)         | 40,025                      | 40,025           | 40,025             |
| Orders                          | 32,313                      | 32,313           | 32,313             |
| Net revenue                     | \$1,853,171                 | \$1,853,171.06   | \$1,853,171.06     |
| Fact rows with an unmatched key | 0                           | 0                | 0                  |

Run times: the full Fabric pipeline 19 minutes; the local initial load about 3 minutes; a local incremental run with new data about 15 seconds.

### Tests

- **DQ regression:** 300 planted problems, all detected.

- **dbt tests:** column tests in schema.yml, plus assert_fact_keys_resolve and assert_reconciliation_balanced.

- **Stream test** (tests/stream_test_inmemory.py, Kafka in memory with mockafka): sends 100,000 events, then the rest plus 3 broken ones; checks the broken ones are rejected as NEG_AMOUNT, BAD_DATE and, after 3 runs, ORPHAN_KEY; replays 5,000 events and checks all are skipped; checks the fact matches the full load exactly.

- **Real Kafka on a laptop:** 252,572 events through Docker Kafka with no failures; result identical to the full load.

- **Real Eventstream:** 22,659 events, all landed.

- **SCD Type 2** (tests/scd2_products_test.py): a rename produces exactly one new current version and closes the old one.

- **Alerts** (tests/alerts_test.py): the Telegram message is built correctly (the call is intercepted), the health check fails and alerts when a fact row loses a key, and the revenue check flags Black Friday 2014 but not an ordinary day.

- **Analysis** (tests/insights_test.py): the z-test matches a textbook example, /billing-2 is a real win and /lander-1's conversion gain is not proven, the forecast's backtest error stays under 15%, and the funnel's orders equal the warehouse's.

- **Ask your data** (tests/ask_test.py): the ten ready-made questions run; nine unsafe queries (DROP, DELETE, two statements, read_csv, a non-public table, COPY, ATTACH, getenv, PRAGMA) are refused; the locked connection refuses file reads and setting changes.

### GitHub Actions (.github/workflows/ci.yml)

Runs on every push to main, every pull request and on demand.

| Job               | Steps                                                                                                                                                                                 |
|-------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Local build       | install requirements → unzip the CSVs → DQ regression test → full load + dbt build (models, snapshot, tests) → assert 40,025 rows and \$1,853,171.06 → source freshness → RFM reconciles with the fact → ask-your-data guardrails → alerts, health and revenue checks → funnel, A/B and forecast checks → build the dbt docs site → SCD Type 2 test → initial load + incremental loads through in-memory Kafka |
| dbt docs site     | publishes the docs site built above to the gh-pages branch (pushes to main only)                                                                                                       |
| Terraform         | terraform fmt -check and terraform validate on infra/terraform; nothing is applied                                                                                                    |
| Cloud definitions | the Fabric pipeline, Eventstream and notebook files parse → no keys or connection strings committed                                                                                   |

Run \#2 on 8 December 2026 passed both jobs; the local build took 1 minute 32 seconds from a clean checkout.

## 12. Repository and how to run

Repository: [Muhammad-Maharem/Cloud-Retail-Data-Lake-and-Data-Warehouse](https://github.com/Muhammad-Maharem/Cloud-Retail-Data-Lake-and-Data-Warehouse). Keys are never committed: the Eventstream connection string lives in a git-ignored env file.

| Path                              | Contents                                                                                                                         |
|-----------------------------------|----------------------------------------------------------------------------------------------------------------------------------|
| cloud/                            | README (step-by-step cloud build), warehouse/ SQL, notebooks/, pipeline/ definition, eventstream/ definition, images/            |
| local/                            | README, scripts/ (DQ and loaders), dbt_project/, streaming/ (producer, consumer), dags/, dashboard/, tests/, docker-compose.yaml |
| .github/workflows/ci.yml          | GitHub Actions                                                                                                                   |
| infra/terraform/                  | the Azure resources as code: resource group, ADLS Gen2 with raw/processed/curated, the Fabric capacity, a monthly budget alert  |
| docs/                             | this documentation (Markdown and PDF), the presentation PDF, the infographic and dashboard_data.json for the web version        |
| Toy Store E-Commerce Database.zip | the source CSVs                                                                                                                  |

### Run the local build

One command on Windows (Docker Desktop only): `cd local` then `.\demo.ps1` (add `-Stream` to send the 2015 events through Kafka too). It unzips the data, starts the containers, waits for Airflow, runs the initial load and opens the dashboard. On Linux or macOS: `make demo`. Step by step:

cd local  
python scripts/get_raw_data.py \# unzip the 6 CSVs into data/raw  
docker compose up -d \# Kafka, Kafka UI, consumer, Airflow, dashboard

1.  In Airflow (localhost:8080) trigger toystore_pipeline with {"source": "initial"}.

2.  Switch on toystore_incremental.

3.  Send events: docker compose run --rm producer --speed 86400.

4.  Watch the topics in Kafka UI (localhost:8081) and the numbers in the dashboard (localhost:8501).

5.  Stop with docker compose stop (not down, which removes the containers).

Without Docker, the same steps run as plain Python; local/README.md lists them.

### Run the cloud build

1.  Resume the adelcap capacity in the Azure portal.

2.  In the Fabric workspace toy-store-project, run pl_toystore_end_to_end.

3.  Open toystore_sales_dashboard or query the views in wh_toystore.

4.  To stream, run the producer with the Eventstream settings in local/.local/eventstream.env.

5.  Pause the capacity when done.

## 13. Challenges and future work

| Challenge                                      | Cause                                                                     | Fix                                                                    |
|------------------------------------------------|---------------------------------------------------------------------------|------------------------------------------------------------------------|
| Incremental fact stopped updating              | initial and incremental loads stamped \_loaded_at in different time zones | both loaders use UTC                                                   |
| Airflow couldn't move landing files on Windows | the consumer writes as root, Airflow runs as another user on a bind mount | loaded files are tracked in ops.processed_files; moves are best-effort |
| Fabric pipeline failed                         | %pip is not allowed inside a pipeline notebook                            | split into nb_pl_ingest and nb_pl_validate, which need no installs     |
| One Eventstream topic for five tables          | an Eventstream exposes a single topic                                     | each event carries a table envelope                                    |
| Items arriving before their order              | events are not strictly ordered across topics                             | ops.pending_records, up to 3 runs                                      |
| Empty Parquet files gave NULL-typed columns    | DuckDB infers NULL type from an empty file                                | the loader converts NULL-typed columns to VARCHAR                      |
| Capacity cost                                  | F2 bills by the hour                                                      | pause after every session                                              |

### Future work

- Connect the Fabric workspace to the repo with Fabric Git integration, so item definitions are versioned automatically. The university tenant currently blocks GitHub as a Git provider in Fabric, so this needs the tenant admin to allow it; until then the item definitions are exported by hand into cloud/ and checked by CI.

- Process the Eventstream events into the gold layer, not only into lh_raw.stream_events.

- Done since the first version: alerts on a failed run or a reconciliation difference (Telegram), SCD Type 2 for products, source freshness, the dbt docs site, Terraform for the Azure resources, customer RFM, ask-your-data, a one-command demo, the Fabric Eventhouse with a real-time KQL dashboard, the conversion funnel, A/B test results, market basket, dbt unit tests, a revenue anomaly alert, a 30-day forecast and row-level security roles in the Power BI model.

- SCD Type 2 for campaigns (dim_traffic) as well, once their attributes start to change.

