-- Website conversion funnel, one row per day x traffic source x device x landing page.
-- Each session is followed through the shop: landing page -> /products -> a product page
-- -> /cart -> /shipping -> billing -> /thank-you-for-your-order (the order).
-- A session counts at a step if it viewed that page at any point.

with pageviews as (

    select website_session_id, website_pageview_id, pageview_url
    from {{ ref('stg_website_pageviews') }}

),

per_session as (

    select
        website_session_id,
        arg_min(pageview_url, website_pageview_id)                                   as landing_page,
        count(*)                                                                     as pageviews,
        max(case when pageview_url = '/products' then 1 else 0 end)                  as reached_products,
        max(case when pageview_url like '/the-%' then 1 else 0 end)                  as reached_product_page,
        max(case when pageview_url = '/cart' then 1 else 0 end)                      as reached_cart,
        max(case when pageview_url = '/shipping' then 1 else 0 end)                  as reached_shipping,
        max(case when pageview_url like '/billing%' then 1 else 0 end)               as reached_billing,
        max(case when pageview_url = '/thank-you-for-your-order' then 1 else 0 end)  as reached_order
    from pageviews
    group by website_session_id

),

sessions as (

    select
        website_session_id,
        cast(created_at as date) as session_date,
        case
            when nullif(trim(utm_source), '') is not null then trim(utm_source)
            when nullif(trim(http_referer), '') is not null then 'organic'
            else 'direct'
        end                                                     as traffic_source,
        coalesce(utm_campaign, 'none')                          as utm_campaign,
        coalesce(nullif(trim(device_type), ''), 'Unknown')      as device_type
    from {{ ref('stg_website_sessions') }}

)

select
    s.session_date,
    s.traffic_source,
    s.utm_campaign,
    s.device_type,
    p.landing_page,
    count(*)                                         as sessions,
    sum(case when p.pageviews = 1 then 1 else 0 end) as bounces,
    sum(p.reached_products)                          as reached_products,
    sum(p.reached_product_page)                      as reached_product_page,
    sum(p.reached_cart)                              as reached_cart,
    sum(p.reached_shipping)                          as reached_shipping,
    sum(p.reached_billing)                           as reached_billing,
    sum(p.reached_order)                             as orders
from per_session p
join sessions s on p.website_session_id = s.website_session_id
group by all
