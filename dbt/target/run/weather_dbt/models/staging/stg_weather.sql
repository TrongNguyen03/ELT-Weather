
  create view "weather"."public_staging"."stg_weather__dbt_tmp"
    
    
  as (
    with source as (
    select
        id,
        timestamp,
        raw -> 'current_weather' ->> 'temperature' as temperature,
        raw -> 'current_weather' ->> 'windspeed' as windspeed,
        raw -> 'current_weather' ->> 'winddirection' as winddirection
    from raw_weather
)

select * from source
  );