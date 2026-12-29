WITH ranked_staging AS (
    SELECT
        id AS staging_id,
        cities AS city_name,
        latitude,
        longitude,
        island_group,
        region,
        forecast_time,
        temperature,
        feels_like,
        min_temp,
        max_temp,
        pressure,
        humidity,
        wind_speed,
        wind_speed_kph,
        sea_level,
        ground_level,
        heat_index_delta,
        diurnal_temp_spread,
        heat_risk_category,
        dew_point_c,
        pressure_diff_hpa,
        est_elevation_m,
        wind_category,
        data_source,
        dag_run_id,
        loaded_at,
        ROUND(
            (EXTRACT(EPOCH FROM (forecast_time::timestamptz - loaded_at)) / 3600.0)::numeric,
            2
        ) AS forecast_horizon_hours,
        ROW_NUMBER() OVER (
            PARTITION BY cities, forecast_time, dag_run_id
            ORDER BY loaded_at DESC, id DESC
        ) AS row_num
    FROM {{ source('weather_raw', 'weather') }}
)

SELECT
    staging_id,
    city_name,
    latitude,
    longitude,
    island_group,
    region,
    forecast_time,
    temperature,
    feels_like,
    min_temp,
    max_temp,
    pressure,
    humidity,
    wind_speed,
    wind_speed_kph,
    sea_level,
    ground_level,
    heat_index_delta,
    diurnal_temp_spread,
    heat_risk_category,
    dew_point_c,
    pressure_diff_hpa,
    est_elevation_m,
    wind_category,
    data_source,
    dag_run_id,
    loaded_at,
    forecast_horizon_hours
FROM ranked_staging
WHERE row_num = 1
