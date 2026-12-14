{{ config(materialized='incremental') }}

-- Append-only: keys never change once given out, so fact rows loaded in earlier
-- runs keep pointing at the right traffic source. New combinations get the next keys.

with sessions as (

    select *
    from {{ ref('stg_website_sessions') }}

),

traffic_sources as (

    select distinct

        coalesce(
            nullif(trim(utm_source), ''),
            'Unknown'
        ) as utm_source,

        coalesce(
            nullif(trim(utm_campaign), ''),
            'Unknown'
        ) as utm_campaign,

        coalesce(
            nullif(trim(utm_content), ''),
            'Unknown'
        ) as utm_content,

        coalesce(
            nullif(trim(http_referer), ''),
            'Unknown'
        ) as http_referer

    from sessions
    union
    select
        'Unknown' as utm_source,
        'Unknown' as utm_campaign,
        'Unknown' as utm_content,
        'Unknown' as http_referer

)

{% if is_incremental() %}
, new_sources as (
    select t.*
    from traffic_sources t
    left join {{ this }} d
        using (utm_source, utm_campaign, utm_content, http_referer)
    where d.traffic_key is null
)
{% endif %}

select

    {% if is_incremental() %}(select coalesce(max(traffic_key), 0) from {{ this }}) + {% endif %}row_number() over (
        order by
            utm_source,
            utm_campaign,
            utm_content,
            http_referer
    ) as traffic_key,

    utm_source,
    utm_campaign,
    utm_content,
    http_referer

from {% if is_incremental() %}new_sources{% else %}traffic_sources{% endif %}
