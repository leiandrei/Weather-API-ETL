{% snapshot snap_weather_forecasts %}

{{
    config(
        target_schema='snapshots',
        unique_key="city_id || '-' || time_id",
        strategy='check',
        check_cols=[
            'risk_profile_id',
            'temperature',
            'feels_like',
            'humidity',
            'pressure',
            'wind_speed_kph',
            'data_source'
        ],
        invalidate_hard_deletes=False
    )
}}

SELECT
    f.city_id,
    f.time_id,
    dt.forecast_time,
    f.risk_profile_id,
    f.temperature,
    f.feels_like,
    f.min_temp,
    f.max_temp,
    f.humidity,
    f.pressure,
    f.wind_speed_kph,
    f.heat_index_delta,
    f.dew_point_c,
    f.forecast_horizon_hours,
    f.data_source,
    f.dag_run_id
FROM {{ source('weather_raw', 'fact_weather_forecasts') }} AS f
JOIN {{ source('weather_raw', 'dim_time') }} AS dt
    ON dt.time_id = f.time_id

{% endsnapshot %}
