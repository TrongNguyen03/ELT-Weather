select
    {{ dbt_utils.generate_surrogate_key([
        'l.location_key',
        't.time_key'
    ]) }} as weather_key,

    l.location_key,
    t.time_key,

    s.ingest_time AT TIME ZONE 'Asia/Ho_Chi_Minh'
        as ingest_time_vn,

    cast(s.temperature as float)   as temperature,
    cast(s.windspeed as float)     as windspeed,
    cast(s.winddirection as float) as winddirection

from {{ ref('stg_weather') }} s
join {{ ref('dim_location') }} l
  on s.city = l.city
join {{ ref('dim_time') }} t
  on (s.timestamp_api AT TIME ZONE 'UTC'
      AT TIME ZONE 'Asia/Ho_Chi_Minh') = t.full_timestamp
