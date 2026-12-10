-- Market basket: which products are bought together.
-- One row per rule "orders that contain A also contain B".
-- Only orders placed after the shop started allowing several products per order are counted,
-- so the rates are not watered down by the years when an order could hold one product only.
--   support    share of orders with both A and B
--   confidence share of orders with A that also have B
--   lift       confidence divided by B's overall share; above 1 means they go together more than chance

with items as (

    select f.order_id, d.date_day as order_date, p.product_name
    from {{ ref('fact_order_items') }} f
    join {{ ref('dim_product') }} p on f.product_key = p.product_key
    join {{ ref('dim_date') }} d    on f.order_date_key = d.date_key

),

orders as (

    select order_id, min(order_date) as order_date, count(distinct product_name) as products
    from items
    group by order_id

),

window_start as (

    select min(order_date) as since from orders where products > 1

),

basket as (

    select distinct i.order_id, i.product_name
    from items i
    join orders o on o.order_id = i.order_id
    where o.order_date >= (select since from window_start)

),

totals as (

    select count(distinct order_id) as orders from basket

),

product_orders as (

    select product_name, count(*) as orders from basket group by product_name

),

pairs as (

    select a.product_name as product_a, b.product_name as product_b, count(*) as orders_together
    from basket a
    join basket b on a.order_id = b.order_id and a.product_name <> b.product_name
    group by 1, 2

)

select
    p.product_a,
    p.product_b,
    p.orders_together,
    pa.orders                                                   as orders_with_a,
    pb.orders                                                   as orders_with_b,
    t.orders                                                    as orders_in_window,
    (select since from window_start)                            as window_start,
    round(p.orders_together * 1.0 / t.orders, 4)                as support,
    round(p.orders_together * 1.0 / pa.orders, 4)               as confidence,
    round((p.orders_together * 1.0 / pa.orders) / (pb.orders * 1.0 / t.orders), 3) as lift
from pairs p
join product_orders pa on pa.product_name = p.product_a
join product_orders pb on pb.product_name = p.product_b
cross join totals t
