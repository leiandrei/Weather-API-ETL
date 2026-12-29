SELECT
    dc.island_group,
    dc.region,
    dc.city_name,
    dt.forecast_date,
    COUNT(*) AS forecast_intervals,
    ROUND(AVG(f.temperature)::numeric, 2) AS avg_temperature_c,
    ROUND(MAX(f.feels_like)::numeric, 2) AS peak_feels_like_c,
    ROUND(AVG(f.humidity)::numeric, 1) AS avg_humidity_pct,
    ROUND(MAX(f.wind_speed_kph)::numeric, 2) AS max_wind_speed_kph,
    SUM(
        CASE
            WHEN dwc.heat_risk_category IN ('Extreme Caution', 'Danger', 'Extreme Danger')
            THEN 1
            ELSE 0
        END
    ) AS elevated_heat_intervals
FROM {{ source('weather_raw', 'fact_weather_forecasts') }} AS f
JOIN {{ source('weather_raw', 'dim_cities') }} AS dc
    ON dc.city_id = f.city_id
JOIN {{ source('weather_raw', 'dim_time') }} AS dt
    ON dt.time_id = f.time_id
JOIN {{ source('weather_raw', 'dim_weather_classification') }} AS dwc
    ON dwc.risk_profile_id = f.risk_profile_id
GROUP BY
    dc.island_group,
    dc.region,
    dc.city_name,
    dt.forecast_date
