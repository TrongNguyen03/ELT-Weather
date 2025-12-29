with weather as (

    select
        f.location_key,
        d.hour,
        d.date,
        avg(f.temperature) as temperature,
        avg(f.windspeed)   as windspeed
    from {{ ref('fact_weather') }} f
    join {{ ref('dim_time') }} d
      on f.time_key = d.time_key
    group by 1, 2, 3
),

air as (

    select
        f.location_key,
        d.hour,
        d.date,
        avg(f.pm2_5)  as pm2_5,
        avg(f.pm10)   as pm10,
        max(f.us_aqi) as us_aqi
    from {{ ref('fact_air_quality') }} f
    join {{ ref('dim_time') }} d
      on f.time_key = d.time_key
    group by 1, 2, 3
)

select
    {{ dbt_utils.generate_surrogate_key([
        'coalesce(w.location_key, a.location_key)',
        'coalesce(w.date, a.date)',
        'coalesce(w.hour, a.hour)'
    ]) }} as environment_hourly_key,

    coalesce(w.location_key, a.location_key) as location_key,
    coalesce(w.date, a.date)                 as date,
    coalesce(w.hour, a.hour)                 as hour,

    -- WEATHER
    w.temperature,
    w.windspeed,

    -- AIR
    a.pm2_5,
    a.pm10,
    a.us_aqi

from weather w
full outer join air a
  on w.location_key = a.location_key
 and w.date = a.date
 and w.hour = a.hour
