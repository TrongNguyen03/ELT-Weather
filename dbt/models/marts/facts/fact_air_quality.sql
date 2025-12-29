select
    {{ dbt_utils.generate_surrogate_key([
        'l.location_key',
        't.time_key'
    ]) }} as air_quality_key,

    l.location_key,
    t.time_key,

    s.ingest_time AT TIME ZONE 'Asia/Ho_Chi_Minh'
        as ingest_time_vn,

    cast(s.pm2_5 as float)            as pm2_5,
    cast(s.pm10 as float)             as pm10,
    cast(s.carbon_monoxide as float)  as carbon_monoxide,
    cast(s.nitrogen_dioxide as float) as nitrogen_dioxide,
    cast(s.sulphur_dioxide as float)  as sulphur_dioxide,
    cast(s.ozone as float)            as ozone,
    cast(s.us_aqi as int)             as us_aqi

from {{ ref('stg_air_quality') }} s
join {{ ref('dim_location') }} l
  on s.city = l.city
join {{ ref('dim_time') }} t
  on (s.timestamp_api AT TIME ZONE 'UTC'
      AT TIME ZONE 'Asia/Ho_Chi_Minh') = t.full_timestamp
