with locations as (

    select distinct
        city,
        raw -> '_meta' ->> 'name'      as city_name,
        (raw -> '_meta' ->> 'latitude')::float  as latitude,
        (raw -> '_meta' ->> 'longitude')::float as longitude
    from raw_weather

    union

    select distinct
        city,
        raw -> '_meta' ->> 'name'      as city_name,
        (raw -> '_meta' ->> 'latitude')::float  as latitude,
        (raw -> '_meta' ->> 'longitude')::float as longitude
    from raw_air_quality
)

select
    {{ dbt_utils.generate_surrogate_key(['city']) }} as location_key,
    city,
    city_name,
    latitude,
    longitude
from locations
