-- Every order in the warehouse shows up as a completed funnel session, and nothing else does.
-- Only a warning: while events stream in, an order can land a few seconds before its last page view.
{{ config(severity='warn') }}
select
    (select sum(orders) from {{ ref('mart_funnel') }})   as funnel_orders,
    (select count(distinct order_id) from {{ ref('fact_order_items') }}) as orders
where coalesce((select sum(orders) from {{ ref('mart_funnel') }}), -1) <> coalesce((select count(distinct order_id) from {{ ref('fact_order_items') }}), -1)
