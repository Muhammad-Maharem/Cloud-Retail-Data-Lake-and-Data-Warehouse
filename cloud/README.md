# Toy Store on Microsoft Fabric

_Adel Mohamed · Data Quality & Testing · 3 Dec 2026_

Today I moved the project onto Microsoft Fabric. I set it up the way our instructor built the Olympics demo: a notebook loads the files, then four Dataflow Gen2 steps take the data from bronze to a finished star schema. Everything sits in a new workspace, **`toy-store-project`**, on our Azure for Students capacity (`adelcap`, F2, Spain Central). I didn't touch the instructor's workspace.

There are two lakehouses, each with its own job.

| Lakehouse | What's in it | Why |
|---|---|---|
| `lh_raw` | The original Maven Fuzzy Factory CSVs, pushed through bronze → silver → gold | This is the actual pipeline. It shows every step we take to get from raw files to a star schema. |
| `lh_modeled` | The six Excel files the team already modeled (Dim_Date, Dim_Time, Dim_Product, Dim_Device, Dim_Traffic, Fact_Order_items) | Our reference ("answer key"). The pipeline output has to match this exactly. |

At the end there's a Power BI dashboard on the `lh_raw` gold tables (section 4).

---

## 1. Raw pipeline (`lh_raw`)

### Notebook: `nb_01_raw_ingestion_and_validation`

- **Cell 1:** downloads `Toy Store E-Commerce Database.zip` straight from this repo and unzips it into `Files/raw`.
- **Cell 2:** writes each CSV out as a Delta table (`raw_orders`, `raw_order_items`, `raw_order_item_refunds`, `raw_products`, `raw_website_sessions`, `raw_website_pageviews`). It reads `"NULL"` strings as real nulls. That matters for the UTM columns.
- **Cell 3:** builds `raw_calendar`, one row per day from 2012 to 2015. It carries ISO week and 17 US retail holidays (Thanksgiving, Black Friday, Cyber Monday and so on), 68 holiday dates in all. The holiday rules are the same ones behind the team's Dim_Date. I checked every day against it.
- **Cell 4:** the validation (results in section 3).

### Dataflow Gen2: `bronze layer`
One query, `bronze_order_lines`. It left-joins `order_items` → `orders` → `website_sessions` → `order_item_refunds`, so each order line carries its session (UTM source, device, referer) and its refund, if there is one. It's the same move the instructor made when he merged `athlete_data` with `noc_regions`.

### Dataflow Gen2: `silver layer`
- `silver_order_lines`: the cleaning step.
  - `channel_group` is a conditional column. No UTM and no referer means **Direct**. No UTM but a referer means **Organic Search**. `socialbook` is **Paid Social**, and everything else is **Paid Search**.
  - Missing UTM values become `direct` / `organic_search` / `none`, and a missing refund becomes 0.
  - It adds `order_date_key` (yyyyMMdd), `order_time_key` (HHmm), `refund_date_key`, `is_refunded`, `gross_margin_usd`, `net_revenue_usd` and `items_qty`.
  - The 0/1 flags become real booleans.
- `silver_dim_device` and `silver_dim_traffic` take their columns from the cleaned lines, then Remove duplicates and Sort. It's the same pattern the instructor used for gender, team, NOC and the rest.
- `silver_dim_product` comes from `raw_products`; launch date is cast to a date.
- `silver_dim_date` is `raw_calendar` plus year, quarter, month, month name, year_month, day of week (Mon=1), weekend and holiday flags.
- `silver_dim_time` is generated inside the dataflow: 1,440 minutes, each with hour, minute, label and day part.

### Dataflow Gen2: `Gold layer`
`gold_dim_device` and `gold_dim_traffic` get surrogate keys from an index column. Date, time and product already have natural keys (yyyyMMdd, HHmm, product id), so their gold versions just fix the column order.

### Dataflow Gen2: `final gold layer`
`gold_fact_order_items`: two merges swap the device and traffic text for their keys, and only the fact columns are kept. That gives the 19 columns the team's Fact_Order_items has.

I kept the M code for all 13 queries as separate `.m` files. I can add them to the repo if the team wants them.

---

## 2. Modeled version (`lh_modeled`)

Notebook `nb_02_load_modeled_star_schema` reads the six Excel files from `Files/` and saves them as `model_*` Delta tables. The Excel files had two problems, and the notebook fixes both:

- Boolean flags (`is_weekend`, `is_holiday`, `is_primary_item`, `is_repeat_session`, `is_refunded`) were stored as **-1 / 0**. That's how Excel and Access store TRUE/FALSE. They're now real `true/false`.
- `full_date` and `launch_date` were stored as text. They're DATE columns now. `refund_date_key` came in as a float with NaN, and it's now a nullable int.

---

## 3. Does the pipeline match the team's model?

Yes, all of it. Cell 4 of the raw notebook joins the gold fact to its dimensions in both lakehouses, puts the types on the same footing, and compares the two tables row by row:

| Check | Raw pipeline (`lh_raw`) | Team model (`lh_modeled`) |
|---|---|---|
| Fact rows | 40,025 | 40,025 |
| Rows that differ | **0** | **0** |
| Total net revenue (USD) | 1,853,171.06 | 1,853,171.06 |
| dim_date / dim_time / dim_product rows | 1,461 / 1,440 / 4 | 1,461 / 1,440 / 4 |

Before building anything in Fabric, I ran the same logic locally in DuckDB against the Excel files. It also came back with zero differences.

One thing to know: traffic keys are numbered differently. In the Excel file, `gsearch / nonbrand` is key 7. In the pipeline it's numbered by sorting channel, then source, then campaign. That's why the comparison matches on the attributes and not on the key number.

---

## 4. Dashboard (`toystore_sales_dashboard`)

The report sits on a Direct Lake semantic model called `toystore_sales_model`, built over the gold tables in `lh_raw`. That means it reads the Delta tables straight from OneLake. There's no import and no scheduled refresh to babysit.

The model has five relationships, each going from the fact to one dimension (many-to-one): date, time, product, traffic, device. On top of those are nine measures: Total Orders, Items Sold, Gross Revenue, Net Revenue, Gross Margin, Refund Amount, Refund Rate, Avg Order Value and Margin %. Notebook cell 6 adds the relationships and measures with semantic-link-labs.

The report itself is one page:

- a year slicer
- five cards: net revenue, orders, gross margin, AOV, refund rate
- monthly net revenue trend
- revenue by device (donut)
- revenue by product and by channel (bars)

The page layout is generated as a report.json in cell 8. Cell 9 is the same thing with the trend sorted oldest to newest.

I checked the model's numbers with DAX (cell 7) before trusting any chart:

| Measure | Value |
|---|---|
| Orders | 32,313 |
| Items sold | 40,025 |
| Gross revenue | $1,938,509.75 |
| Net revenue | $1,853,171.06 |
| Gross margin | $1,216,139.50 |
| Refunds | $85,338.69 (4.4%) |
| Avg order value | $59.99 |

Net revenue by year comes out at 120,376 / 376,201 / 1,027,470 / 329,124 for 2012–2015. Keep in mind 2015 only runs to March. Mr. Fuzzy brings in about 62% of revenue, paid search about 80%, and desktop about 86%.

Two notes. Building a semantic model needs a Power BI Pro licence, so a free account gets "Free User cannot apply model changes"; the 60-day Pro trial was enough. And after you change relationships, refresh the model once (`labs.refresh_semantic_model`), or DAX queries fail with "relationship ... needs to be recalculated".

---

## 5. Things that went wrong (so nobody hits them again)

- **Error 430, TooManyRequestsForCapacity.** An F2 capacity runs one Spark session at a time. If a notebook is left open with a live session, the next notebook won't start. Stop the session from the toolbar, or cancel it in Monitor. The instructor's notebook hit the same error.
- **Lakehouse schemas.** `lh_raw` has schemas switched on (`dbo`). When you pick a dataflow destination, expand the lakehouse and choose `dbo`, or the Choose button stays greyed out.
- **Only 5 Dataflow Gen2 items can be open at once.** Close the tabs you aren't using.
- **Cost.** The capacity charges by the hour while it's running. **Pause `adelcap` in the Azure portal when you're done.** We had $96 of the $100 student credit left today, and it expires on 26 Oct 2027.

---

## 6. How to run it again

1. Resume `adelcap` in the Azure portal.
2. Run `nb_01_raw_ingestion_and_validation`, cells 1–3. Then stop the session.
3. Refresh the dataflows in this order: `bronze layer` → `silver layer` → `Gold layer` → `final gold layer`.
4. Run cell 4 of the notebook to compare against `lh_modeled`.
5. Open `toystore_sales_dashboard`. Direct Lake picks up the new data by itself.
6. To refresh the ADLS zones, run `nb_03_adls_zones`. To rebuild the warehouse, run `nb_04_warehouse_load` (sections 7 and 8).
7. Pause `adelcap`.

Or skip steps 2 to 6 and run `pl_toystore_end_to_end`, which does all of them in order (section 9).

---

## 7. ADLS Gen2 zones (`adelstorge10rg`)

The documentation puts the lake on Azure Data Lake Storage Gen2 with three zones, so on 6 Dec I filled the storage account we had created and never used. `adelstorge10rg` already had the hierarchical namespace switched on. It just had nothing in it.

| Container | What's in it (under `toystore/`) | Comes from |
|---|---|---|
| `raw` | The six source CSVs, byte for byte | `lh_raw` → `Files/raw` |
| `processed` | The validated, typed tables as Parquet | the `raw_*` tables in `lh_raw` |
| `curated` | The star schema as Parquet (5 dims + `fact_order_items`) | the `gold_*` tables in `lh_raw` |

The notebook `nb_03_adls_zones` does all of it in one go. It creates the containers if they're missing, copies the files and writes the Parquet. The code is in [`notebooks/nb_03_adls_zones.py`](notebooks/nb_03_adls_zones.py).

No keys or SAS tokens are involved. Fabric reaches the storage account with my own Entra login, so the one thing it needed was a role: I gave my account **Storage Blob Data Contributor** on `adelstorge10rg` only (not on the resource group or the subscription). Owner on the subscription is not enough on its own, because Owner covers managing the account, not reading or writing the data inside it.

The run took about a minute. In the portal you can see the three containers next to `$logs`, and `curated/toystore/` holds the six star-schema folders.

## 8. Warehouse (`wh_toystore`)

The lakehouse already answers every question through its SQL endpoint. Still, the documentation asks for a proper warehouse with T-SQL, so I added one: `wh_toystore`, in the same workspace.

It loads with cross-database `CREATE TABLE ... AS SELECT` straight from `lh_raw`. Nothing gets copied by hand and there's no pipeline in between. It takes the five dims, the fact, and two session-level tables (`website_sessions`, `orders`). The conversion questions need every session, including the ones that never ordered, and the fact table only has the sessions that did.

On top of that there are four views, one per business question:

| View | Answers |
|---|---|
| `vw_quarterly_trend` | Q1, Q2, Q4: sessions, orders, conversion, revenue per order and per session, by quarter |
| `vw_channel_performance` | Q3: the same channel grouping as the silver layer (Direct, Organic Search, Paid Search, Paid Social) |
| `vw_campaign_performance` | Q3 in more detail, by `utm_source` / `utm_campaign` |
| `vw_sales_by_product_month` | Gross revenue, net revenue and margin by product and month |

The SQL is in [`warehouse/`](warehouse/): `01_load_star_schema.sql`, `02_checks.sql` and `03_business_questions.sql`. The notebook `nb_04_warehouse_load` is a Python notebook that runs the same SQL through `%%tsql` cells, one batch per cell, so rebuilding the warehouse is a single click.

What I checked afterwards, straight in the warehouse SQL editor:

| Check | Result |
|---|---|
| `fact_order_items` rows | 40,025 (same as gold and as the local dbt build) |
| `website_sessions` / `orders` | 472,871 / 32,313 |
| Fact rows with a key that doesn't match a dimension | 0 |
| Net revenue | $1,853,171.06 |
| Paid Search revenue (`vw_channel_performance`) | $1,544,817 |
| Quarters in `vw_quarterly_trend` | 13 (2012-Q1 to 2015-Q1) |

All of it matches the dashboard and the Airflow run in [`local/`](../local/), so the three builds (Fabric dataflows, the warehouse and dbt on DuckDB) agree with each other.

A small trap: the Fabric SQL editor doesn't split on `GO`. Each `CREATE VIEW` has to be run on its own, which is why the notebook keeps them in separate cells. Also, a query can't mix `sys.views` with user tables ("not supported in distributed processing mode"), so check the views with a separate query.

---

## 9. One pipeline for the whole run (`pl_toystore_end_to_end`)

With the instructor we built `Pipeline_1`: four Refresh Dataflow activities in a row (bronze → silver → gold → final gold), each waiting for the one before it to succeed. I built the same thing for our project, but made it cover the whole run. It now starts from the raw files and ends at the warehouse, so one click (or one schedule) runs the entire project:

| # | Activity | Type | What it does |
|---|---|---|---|
| 1 | `ingest` | Notebook (`nb_pl_ingest`) | Downloads the CSVs, loads the `raw_*` tables, builds the calendar |
| 2–5 | `bronze`, `silver`, `gold`, `final_gold` | Refresh Dataflow | The same four dataflows as before, in the same order as the instructor's pipeline |
| 6 | `validate_vs_model` | Notebook (`nb_pl_validate`) | Checks the gold star schema against the team's modeled tables in `lh_modeled` |
| 7 | `adls_zones` | Notebook (`nb_03_adls_zones`) | Copies raw / processed / curated to ADLS Gen2 |
| 8 | `warehouse_load` | Notebook (`nb_04_warehouse_load`) | Rebuilds `wh_toystore` and its four views |

Every step runs only if the one before it succeeded, so a failure stops the run where it happened and the Monitor page shows which step it was. The definition is in [`pipeline/pl_toystore_end_to_end.json`](pipeline/pl_toystore_end_to_end.json).

Why two new small notebooks instead of `nb_01`: `nb_01` also holds the one-off cells that set up the semantic model and the report, and one of them runs `%pip install`. Fabric refuses `%pip` inside a pipeline run (`MagicUsageError`), and those cells shouldn't run every time anyway. So `nb_pl_ingest` has cells 1–3 of `nb_01` and `nb_pl_validate` has cell 4. `nb_01` stays as it was, as the record of how we set things up.

The first full run on 8 Dec took 19 minutes, and every step succeeded:

| Activity | Time |
|---|---|
| ingest | 2m 24s |
| bronze | 3m 22s |
| silver | 2m 36s |
| gold | 2m 37s |
| final_gold | 2m 37s |
| validate_vs_model | 1m 24s |
| adls_zones | 2m 40s |
| warehouse_load | 1m 07s |

![The pipeline run in the Monitoring hub](images/pipeline_run.jpg)

The pipeline has no schedule, for the same reason as the Airflow DAG: the source files don't change. To run it, resume `adelcap`, open `pl_toystore_end_to_end` and press Run, then pause the capacity when it's done. On an F2 the run costs roughly 20 minutes of capacity time.

---

## 10. Live events with Eventstream (`es_toystore_events`)

The local build streams the 2015 events through Kafka (see [`local/README.md`](../local/README.md)). On the cloud side, the same producer sends them to a Fabric Eventstream instead:

```
streaming/producer.py ──Kafka protocol──► es_toystore_events ──► lh_raw.stream_events (Delta)
 (on the laptop)          (custom endpoint     (default stream)      one row per event
                           "toystore-producer")
```

- **Source:** a custom endpoint. It speaks the Kafka protocol, so `producer.py` needed no new library. It only needs four settings: `KAFKA_BOOTSTRAP`, `KAFKA_SINGLE_TOPIC`, `KAFKA_SASL_USERNAME` and `KAFKA_SASL_PASSWORD`. The values come from the source's Details → Kafka → SAS Key Authentication page and go in a local `.env` file that git ignores. The key never goes into the repo.
- **One topic, one shape:** an Eventstream endpoint has a single topic, so in this mode every event is sent in the same envelope: `table`, `record_key`, `event_time` and `payload`, where `payload` is the original row as JSON. All six tables then fit in one Delta table, and splitting them out later is a `WHERE table = '...'`.
- **Destination:** the `stream_events` table in `lh_raw`. Rows are written every 60 seconds or 5,000 events, whichever comes first.

The definition (without any keys) is in [`eventstream/es_toystore_events.json`](eventstream/es_toystore_events.json).

**Test run, 8 Dec.** I replayed the first week of 2015 at one store hour per second (`--until 2015-01-08 --speed 3600 --bad-events 3`). That took about 3 minutes from the laptop. Every event arrived:

| Table | Sent | In `stream_events` |
|---|---|---|
| website_pageviews | 15,758 | 15,758 |
| website_sessions | 5,819 | 5,819 |
| order_items | 605 + 1 broken | 606 |
| orders | 454 + 1 broken | 455 |
| order_item_refunds | 20 + 1 broken | 21 |
| **Total** | **22,659** | **22,659** |

![Event counts per table in stream_events](images/eventstream_stream_events.jpg)

The three broken events land too (one of them shows `not a date` as its time), because the Eventstream only carries events and doesn't check them. Checking happens on the way into the model, the same as the local incremental load.

**Cost.** A running Eventstream takes capacity units even when nothing is flowing. After the test I paused it (Eventstream → Pause) and paused `adelcap`. To run it again: resume the capacity, resume the Eventstream, then run the producer.

## 11. Real-time analytics: Eventhouse `eh_toystore` and the dashboard `rtd_toystore_live`

The same Eventstream now has a second destination: the Eventhouse `eh_toystore` (a KQL database), table `stream_events`. Every event goes to both places: the lakehouse keeps the history for the batch side, the Eventhouse answers queries a few seconds after an event arrives.

- **Backfill.** The 22,659 events sent before the Eventhouse existed were copied in once from `lh_raw.stream_events` through an external table over the lakehouse's Delta files (commands in [`realtime/eh_toystore.kql`](realtime/eh_toystore.kql)).
- **Real-Time dashboard `rtd_toystore_live`.** Nine KQL tiles, refreshed every 30 seconds: events received (22,659), orders (455), revenue ($27,863.94), broken events caught (3, the three planted ones), events ingested in the last 10 minutes, events by table, orders per hour, revenue by product and the latest 25 events. The queries are in [`realtime/rtd_toystore_live.kql`](realtime/rtd_toystore_live.kql).
- **To see it move:** resume `adelcap`, open `rtd_toystore_live`, run the producer (`local/.local/6_send_to_eventstream.cmd` on the team laptop) and watch the counts rise. Pause the capacity afterwards.

## 12. The workspace in Git (`cloud/fabric`)

The definitions of every item in this workspace are exported to [`fabric/items`](fabric/items) with
the Fabric CLI and checked by CI on every pull request. Fabric's built-in Git integration is closed
on the DEPI tenant, so [`fabric/README.md`](fabric/README.md) explains why and how to refresh the export.
