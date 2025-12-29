dùng psql để kiểm tra: docker exec -it postgres psql -U postgres -d weather

-- Xem dữ liệu RAW
SELECT * FROM raw_weather LIMIT 5;

-- Xem dữ liệu staging
SELECT * FROM public_staging.stg_weather LIMIT 5;

-- Xem dữ liệu marts (cleaned)
SELECT * FROM public_marts.dim_weather LIMIT 5;
SELECT * FROM public_marts.dim_air_quality;
SELECT * FROM public_marts.dim_time;
SELECT * FROM public_marts.dim_location; 
SELECT * FROM public_marts.fact_weather_measurement;
SELECT * FROM public_marts.fact_environment_hourly;

lệnh SQL show weather city: 
SELECT
    l.city_name,
    f.ingest_time_vn,
    f.temperature,
    f.windspeed,
    f.winddirection
FROM public_marts.fact_weather f
JOIN public_marts.dim_location l
  ON f.location_key = l.location_key
ORDER BY l.city_name, ingest_time_vn
