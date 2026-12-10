# Cloud Retail Data Lake and Data Warehouse

DEPI graduation project, Data Engineering track. We take the Maven Fuzzy Factory toy-store data (about 1.7 million rows across six tables: sessions, pageviews, orders, order items, refunds and products) and turn it into a star schema that answers four business questions. Those questions cover traffic and order growth, conversion, which channels and campaigns pay off, and revenue per order and per session.

The project is built twice, on purpose. Once in the cloud on Microsoft Fabric and Azure, and once on a laptop with open-source tools. Both builds give the same numbers, and that's the main check that the logic is right.

![Project roadmap: from requirements to dashboards, cloud and local](docs/project_infographic.png)

## What's where

| Folder / file | What it is |
|---|---|
| [`cloud/`](cloud/) | The cloud build on Microsoft Fabric and Azure. Its README walks through it step by step: lakehouses, Dataflow Gen2 bronze → silver → gold, the Power BI dashboard, ADLS Gen2 zones, the warehouse, the end-to-end pipeline and the Eventstream. Code sits in `warehouse/`, `notebooks/`, `pipeline/` and `eventstream/`. |
| [`local/`](local/) | The local build: Airflow runs Python data-quality checks, then dbt builds the star schema in DuckDB. Initial load, incremental loads every 5 minutes, Kafka streaming with Kafka UI, and a Streamlit dashboard. It has its own README. |
| [`.github/workflows/ci.yml`](.github/workflows/ci.yml) | GitHub Actions. On every push it unzips the data, runs the data-quality regression test, builds and tests the star schema with dbt (unit tests included), checks the headline numbers, checks the funnel, A/B statistics and forecast, and replays the incremental + Kafka path in memory. A second job checks the Fabric pipeline, Eventstream and notebook definitions and that no keys were committed. |
| `Toy Store E-Commerce Database.zip` | The source CSVs |
| `DEPI_Project_Documentation.pdf` | The project documentation (requirements, design, data-quality rules) |
| [`docs/presentation.pdf`](docs/presentation.pdf) | The project presentation (30 slides) |
| [`docs/documentation.md`](docs/documentation.md) · [PDF](docs/documentation.pdf) | Full technical documentation: architecture, both builds, data flow, modeling, data quality, dashboards, tool choices, tests |
| [`docs/demo_video_script.md`](docs/demo_video_script.md) | Scene by scene script for a 3-minute demo video of the whole project |
| Online dashboard | [toystore-depi.streamlit.app](https://toystore-depi.streamlit.app) (sign-in), built from `local/dashboard/`: sales, conversion funnel, A/B tests, market basket, customers (RFM), a 30-day forecast, ask-your-data and pipeline health |
| [`infra/terraform/`](infra/terraform/) | The Azure resources as code (resource group, ADLS Gen2 zones, Fabric capacity, budget alert). CI validates it; nothing is applied automatically. |
| dbt docs site | Every model, column, test and the lineage graph, rebuilt by CI on every push to the `gh-pages` branch (Settings → Pages → Deploy from branch `gh-pages` to put it online) |

## The cloud build in one picture

```
CSV files ──► lh_raw (Fabric lakehouse)
                │  notebook: load + validate
                │  Dataflow Gen2: bronze ► silver ► gold (star schema)
                ├──► Power BI dashboard (Direct Lake)
                ├──► ADLS Gen2 adelstorge10rg: raw / processed / curated
                └──► Fabric Warehouse wh_toystore + 4 SQL views

All of it runs in order from one Fabric pipeline, pl_toystore_end_to_end.

producer.py ──► Eventstream es_toystore_events ──► lh_raw.stream_events   (live events)
                                              └──► Eventhouse eh_toystore ──► Real-Time dashboard rtd_toystore_live (KQL)
```

Everything runs on an F2 capacity paid from an Azure for Students subscription. Pause the capacity when you're done; it bills by the hour.

## Headline numbers

| | |
|---|---|
| Order items in the fact table | 40,025 (32,313 orders) |
| Gross / net revenue | $1,938,509.75 / $1,853,171.06 |
| Fact rows with an unmatched key | 0 |
| Planted data problems caught by the DQ step (test run) | 300 of 300 |

## Team

DEPI Data Engineering track.
