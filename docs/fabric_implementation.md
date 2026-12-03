# Fabric implementation – Toy Store data platform

_Adel Mohamed · Data Quality & Testing · 3 Dec 2026_

Today I moved the project onto Microsoft Fabric. I set it up the way our instructor built the Olympics demo: a notebook loads the files, then four Dataflow Gen2 steps take the data from bronze to a finished star schema. Everything sits in a new workspace, **`toy-store-project`**, on our Azure for Students capacity (`adelcap`, F2, Spain Central). I didn't touch the instructor's workspace.

There are two lakehouses, and each one tells a different part of the story.

| Lakehouse | What's in it | Why |
|---|---|---|
| `lh_raw` | The original Maven Fuzzy Factory CSVs, pushed through bronze → silver → gold | This is the actual pipeline. It shows every step we take to get from raw files to a star schema. |
| `lh_modeled` | The six Excel files the team already modeled (Dim_Date, Dim_Time, Dim_Product, Dim_Device, Dim_Traffic, Fact_Order_items) | Our reference ("answer key"). The pipeline output has to match this exactly. |

At the end there's a Power BI dashboard on the `lh_raw` gold tables (section 4).

---

## 1. Raw pipeline (`lh_raw`)

### Notebook – `nb_01_raw_ingestion_and_validation`

- **Cell 1:** downloads `Toy Store E-Commerce Database.zip` straight from this repo and unzips it into `Files/raw`.
- **Cell 2:** writes each CSV out as a Delta table (`raw_orders`, `raw_order_items`, `raw_order_item_refunds`, `raw_products`, `raw_website_sessions`, `raw_website_pageviews`). It reads `"NULL"` strings as real nulls. That matters for the UTM columns.
- **Cell 3:** builds `raw_calendar`, one row per day from 2012 to 2015. It carries ISO week and 17 US retail holidays (Thanksgiving, Black Friday, Cyber Monday and so on), 68 holiday dates in all. The holiday rules are the same ones behind the team's Dim_Date. I checked every day against it.
- **Cell 4:** the validation (results in section 3).

### Dataflow Gen2 – `bronze layer`
One query, `bronze_order_lines`. It left-joins `order_items` → `orders` → `website_sessions` → `order_item_refunds`, so each order line carries its session (UTM source, device, referer) and its refund, if there is one. It's the same move the instructor made when he merged `athlete_data` with `noc_regions`.

### Dataflow Gen2 – `silver layer`
- `silver_order_lines`: the cleaning step.
  - `channel_group` is a conditional column. No UTM and no referer means **Direct**. No UTM but a referer means **Organic Search**. `socialbook` is **Paid Social**, and everything else is **Paid Search**.
  - Missing UTM values become `direct` / `organic_search` / `none`, and a missing refund becomes 0.
  - It adds `order_date_key` (yyyyMMdd), `order_time_key` (HHmm), `refund_date_key`, `is_refunded`, `gross_margin_usd`, `net_revenue_usd` and `items_qty`.
  - The 0/1 flags become real booleans.
- `silver_dim_device` and `silver_dim_traffic` take their columns from the cleaned lines, then Remove duplicates and Sort. It's the same pattern the instructor used for gender, team, NOC and the rest.
- `silver_dim_product` comes from `raw_products`; launch date is cast to a date.
- `silver_dim_date` is `raw_calendar` plus year, quarter, month, month name, year_month, day of week (Mon=1), weekend and holiday flags.
- `silver_dim_time` is generated inside the dataflow: 1,440 minutes, each with hour, minute, label and day part.

### Dataflow Gen2 – `Gold layer`
`gold_dim_device` and `gold_dim_traffic` get surrogate keys from an index column. Date, time and product already have natural keys (yyyyMMdd, HHmm, product id), so their gold versions just fix the column order.

### Dataflow Gen2 – `final gold layer`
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
6. Pause `adelcap`.
