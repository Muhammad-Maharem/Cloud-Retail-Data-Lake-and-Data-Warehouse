{{ config(materialized='incremental') }}

-- Append-only, like dim_traffic: existing keys never change.

with sessions as (

    select *
    from {{ ref('stg_website_sessions') }}

),

devices as (

    select distinct
        coalesce(
            nullif(trim(device_type), ''),
            'Unknown'
        ) as device_type
    from sessions
    union
    select 'Unknown' as device_type

)

{% if is_incremental() %}
, new_devices as (
    select v.*
    from devices v
    left join {{ this }} d using (device_type)
    where d.device_key is null
)
{% endif %}

select
    {% if is_incremental() %}(select coalesce(max(device_key), 0) from {{ this }}) + {% endif %}row_number() over (
        order by device_type
    ) as device_key,

    device_type

from {% if is_incremental() %}new_devices{% else %}devices{% endif %}
