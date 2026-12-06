-- KPI: 0 orphan foreign keys in the warehouse.
-- Every fact row must find its date, time, product, device and traffic row.
select order_item_id
from {{ ref('fact_order_items') }}
where order_date_key is null
   or order_time_key is null
   or product_key is null
   or device_key is null
   or traffic_key is null
