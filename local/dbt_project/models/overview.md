{% docs __overview__ %}
# Toy Store Data Platform · dbt project

DEPI graduation project, Data Engineering track. Team: Seif · Mohamed · Nourhan · Kerlos · Mohamed · Adel.

This site is built by GitHub Actions from the dbt project in `local/dbt_project` on every push.
Click the blue button at the bottom right for the **lineage graph**.

## Layers

| Layer | Where | What |
|---|---|---|
| ODS | sources `ods.*` | validated rows from the six CSVs and the Kafka events, with `_run_id`, `_source_file`, `_loaded_at` |
| Staging | `stg_*` views | names and types cleaned, one model per source table |
| Marts | `fact_order_items`, `dim_*` | the star schema: one row per order item, five dimensions |
| Customer value | `mart_customer_rfm` | recency, frequency and money per customer, scored 1-5, with a segment |
| History | snapshot `snap_products` | SCD Type 2: every version of a product's name with valid-from / valid-to |

## Checks

- column tests in `schema.yml`, plus `assert_reconciliation_balanced` (every incoming row is loaded,
  rejected, a duplicate or waiting) and `assert_fact_keys_resolve` (no fact row without a dimension)
- `dbt source freshness` on the ODS: warn after 12 hours without new rows, fail after 7 days
- headline numbers checked in CI: 40,025 order items, $1,853,171.06 net revenue

Repository: [Muhammad-Maharem/Cloud-Retail-Data-Lake-and-Data-Warehouse](https://github.com/Muhammad-Maharem/Cloud-Retail-Data-Lake-and-Data-Warehouse)
{% enddocs %}
