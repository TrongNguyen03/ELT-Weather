with src as (

    select distinct
        (timestamp_api AT TIME ZONE 'UTC'
         AT TIME ZONE 'Asia/Ho_Chi_Minh') as timestamp_api_vn
    from {{ ref('stg_weather') }}

    union

    select distinct
        (timestamp_api AT TIME ZONE 'UTC'
         AT TIME ZONE 'Asia/Ho_Chi_Minh') as timestamp_api_vn
    from {{ ref('stg_air_quality') }}

)

select
    to_char(timestamp_api_vn, 'YYYYMMDDHH24MI')::bigint
        as time_key,

    timestamp_api_vn as full_timestamp,
    date(timestamp_api_vn) as date,

    extract(year   from timestamp_api_vn) as year,
    extract(month  from timestamp_api_vn) as month,
    extract(day    from timestamp_api_vn) as day,
    extract(hour   from timestamp_api_vn) as hour,
    extract(minute from timestamp_api_vn) as minute,
    extract(dow    from timestamp_api_vn) as weekday

from src
