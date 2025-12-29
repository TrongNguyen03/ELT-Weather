with source as (

    select
        id,
        city,
        timestamp_api,
        ingest_time,

        raw ->> 'pm2_5'            as pm2_5,
        raw ->> 'pm10'             as pm10,
        raw ->> 'carbon_monoxide'  as carbon_monoxide,
        raw ->> 'nitrogen_dioxide' as nitrogen_dioxide,
        raw ->> 'sulphur_dioxide'  as sulphur_dioxide,
        raw ->> 'ozone'            as ozone,
        raw ->> 'us_aqi'           as us_aqi

    from raw_air_quality
)

select * from source
