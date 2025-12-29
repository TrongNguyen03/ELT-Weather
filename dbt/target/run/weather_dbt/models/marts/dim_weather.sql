
  create view "weather"."public_marts"."dim_weather__dbt_tmp"
    
    
  as (
    select
    id,
    timestamp,
    cast(temperature as float) as temperature,
    cast(windspeed as float) as windspeed,
    cast(winddirection as float) as winddirection
from "weather"."public_staging"."stg_weather"
  );