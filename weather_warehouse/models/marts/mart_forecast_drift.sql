WITH versioned_forecasts AS (
    SELECT
        city_id,
        time_id,
        forecast_time,
        temperature,
        feels_like,
        humidity,
        wind_speed_kph,
        forecast_horizon_hours,
        data_source,
        dbt_valid_from,
        dbt_valid_to,
        ROW_NUMBER() OVER (
            PARTITION BY city_id, time_id
            ORDER BY dbt_valid_from ASC
        ) AS revision_number,
        FIRST_VALUE(temperature) OVER (
            PARTITION BY city_id, time_id
            ORDER BY dbt_valid_from ASC
        ) AS initial_temperature_c
    FROM {{ ref('snap_weather_forecasts') }}
)

SELECT
    vf.city_id,
    dc.city_name,
    dc.island_group,
    vf.time_id,
    vf.forecast_time,
    vf.revision_number,
    vf.forecast_horizon_hours,
    vf.initial_temperature_c,
    vf.temperature AS revised_temperature_c,
    ROUND((vf.temperature - vf.initial_temperature_c)::numeric, 2) AS temp_drift_c,
    vf.data_source,
    vf.dbt_valid_from,
    vf.dbt_valid_to,
    (vf.dbt_valid_to IS NULL) AS is_current_forecast
FROM versioned_forecasts AS vf
JOIN {{ source('weather_raw', 'dim_cities') }} AS dc
    ON dc.city_id = vf.city_id
