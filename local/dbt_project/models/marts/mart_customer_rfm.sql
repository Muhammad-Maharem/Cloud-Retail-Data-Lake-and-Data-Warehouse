-- Customer value (RFM): one row per customer (user_id), built from the fact table.
--   Recency   days from the customer's last order to the last order in the data
--   Frequency number of orders
--   Monetary  net revenue after refunds
-- Each is scored 1 (low) to 5 (high). Most customers buy once, so frequency is scored by the
-- count itself (1 order = 1, 2 orders = 4, 3 or more = 5) instead of by fifths.

with orders as (

    select
        f.user_id,
        f.order_id,
        min(d.date_day)                       as order_date,
        sum(f.net_revenue_usd)                as net_revenue_usd,
        count(*)                              as items,
        max(case when f.is_primary_item = 1 then p.product_name end) as primary_product
    from {{ ref('fact_order_items') }} f
    join {{ ref('dim_date') }} d     on f.order_date_key = d.date_key
    join {{ ref('dim_product') }} p  on f.product_key = p.product_key
    group by 1, 2

),

customers as (

    select
        user_id,
        min(order_date)                                       as first_order_date,
        max(order_date)                                       as last_order_date,
        count(*)                                              as orders,
        sum(items)                                            as items,
        sum(net_revenue_usd)                                  as net_revenue_usd,
        arg_min(primary_product, (order_date, order_id))       as first_product
    from orders
    group by 1

),

scored as (

    select
        c.*,
        date_diff('day', c.last_order_date, (select max(order_date) from orders))  as recency_days,
        date_diff('day', c.first_order_date, c.last_order_date)                    as tenure_days,
        round(c.net_revenue_usd / c.orders, 2)                                     as avg_order_value_usd,
        ntile(5) over (order by date_diff('day', c.last_order_date,
                                          (select max(order_date) from orders)) desc) as r_score,
        case when c.orders >= 3 then 5 when c.orders = 2 then 4 else 1 end         as f_score,
        ntile(5) over (order by c.net_revenue_usd)                                 as m_score
    from customers c

)

select
    *,
    orders > 1 as is_repeat,
    case
        when f_score >= 4 and r_score >= 4 then 'Champions'
        when f_score >= 4                  then 'Loyal'
        when r_score >= 4 and m_score >= 4 then 'Promising big spenders'
        when r_score >= 4                  then 'New customers'
        when r_score = 3                   then 'Needs attention'
        when m_score >= 4                  then 'Big spenders at risk'
        else 'Hibernating'
    end as segment
from scored
