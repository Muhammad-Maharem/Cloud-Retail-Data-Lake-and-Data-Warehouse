-- Results of the A/B tests the shop ran, one row per test and page version.
-- The tests are listed in the seed ab_tests (pages compared, dates, which traffic).
-- Landing tests: a session belongs to the version it landed on.
-- Billing test: a session belongs to the first billing page it saw.
-- The p-value is worked out in the dashboard from these counts (two-proportion z-test).

with tests as (

    select * from {{ ref('ab_tests') }}

),

pageviews as (

    select website_session_id, website_pageview_id, pageview_url
    from {{ ref('stg_website_pageviews') }}

),

per_session as (

    select
        website_session_id,
        arg_min(pageview_url, website_pageview_id)                          as landing_page,
        arg_min(case when pageview_url like '/billing%' then pageview_url end,
                case when pageview_url like '/billing%' then website_pageview_id end)
                                                                             as billing_page,
        count(*)                                                             as pageviews,
        max(case when pageview_url = '/thank-you-for-your-order' then 1 else 0 end) as ordered
    from pageviews
    group by website_session_id

),

sessions as (

    select website_session_id, cast(created_at as date) as session_date, utm_source, utm_campaign
    from {{ ref('stg_website_sessions') }}

),

in_test as (

    select
        t.test_id,
        t.test_name,
        t.page_kind,
        t.start_date,
        t.end_date,
        case when t.page_kind = 'landing' then p.landing_page else p.billing_page end as page,
        case when (case when t.page_kind = 'landing' then p.landing_page else p.billing_page end)
                  = t.control_page then 'control' else 'variant' end              as version,
        p.pageviews,
        p.ordered
    from tests t
    join sessions s
        on s.session_date between cast(t.start_date as date) and cast(t.end_date as date)
       and (t.utm_source is null or s.utm_source = t.utm_source)
       and (t.utm_campaign is null or s.utm_campaign = t.utm_campaign)
    join per_session p on p.website_session_id = s.website_session_id
    where (case when t.page_kind = 'landing' then p.landing_page else p.billing_page end)
          in (t.control_page, t.variant_page)

)

select
    test_id,
    any_value(test_name)                                  as test_name,
    any_value(page_kind)                                  as page_kind,
    min(cast(start_date as date))                         as start_date,
    min(cast(end_date as date))                           as end_date,
    version,
    page,
    count(*)                                              as sessions,
    sum(case when pageviews = 1 then 1 else 0 end)        as bounces,
    sum(ordered)                                          as orders,
    round(sum(ordered) * 1.0 / count(*), 4)               as conversion_rate,
    round(sum(case when pageviews = 1 then 1 else 0 end) * 1.0 / count(*), 4) as bounce_rate
from in_test
group by test_id, version, page
