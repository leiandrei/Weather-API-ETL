#!/usr/bin/env bash
set -euo pipefail

PROJECT_DIR="weather_warehouse"
PROFILES_DIR="weather_warehouse"

if [ -x "/home/airflow/dbt_venv/bin/dbt" ]; then
    DBT_BIN="/home/airflow/dbt_venv/bin/dbt"
else
    DBT_BIN="dbt"
fi

if [ -z "${WAREHOUSE_USER:-}" ] && [ -f ".env" ]; then
    eval "$(python -c "import shlex; from dotenv import dotenv_values; vals = dotenv_values('.env'); keys = ('WAREHOUSE_USER', 'WAREHOUSE_PASSWORD', 'WAREHOUSE_DB'); print('\n'.join(f'export {k}={shlex.quote(vals[k])}' for k in keys if vals.get(k)))" | tr -d '\r')"
    export WAREHOUSE_HOST="${WAREHOUSE_HOST:-127.0.0.1}"
    export WAREHOUSE_PORT="${WAREHOUSE_PORT:-5433}"
fi

echo "=== 1. Creating dbt directory structure ==="
mkdir -p "${PROJECT_DIR}/models/staging" "${PROJECT_DIR}/models/marts" "${PROJECT_DIR}/snapshots"

echo "=== 2. Writing dbt_project.yml, sources, models, snapshots, and schema tests ==="

cat << 'EOF' > "${PROJECT_DIR}/dbt_project.yml"
name: weather_warehouse
version: 1.0.0
config-version: 2

profile: weather_warehouse

model-paths: ["models"]
snapshot-paths: ["snapshots"]
target-path: "target"
clean-targets:
  - "target"
  - "dbt_packages"

models:
  weather_warehouse:
    staging:
      +materialized: view
    marts:
      +materialized: table

snapshots:
  weather_warehouse:
    +target_schema: snapshots
EOF

cat << 'EOF' > "${PROJECT_DIR}/models/staging/sources.yml"
version: 2

sources:
  - name: weather_raw
    schema: public
    tables:
      - name: weather
      - name: dim_cities
      - name: dim_time
      - name: dim_weather_classification
      - name: fact_weather_forecasts
EOF

cat << 'EOF' > "${PROJECT_DIR}/models/staging/stg_weather.sql"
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
EOF

cat << 'EOF' > "${PROJECT_DIR}/snapshots/snap_weather_forecasts.sql"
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
EOF

cat << 'EOF' > "${PROJECT_DIR}/models/marts/mart_regional_weather_summary.sql"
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
EOF

cat << 'EOF' > "${PROJECT_DIR}/models/marts/mart_forecast_drift.sql"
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
EOF

cat << 'EOF' > "${PROJECT_DIR}/models/schema.yml"
version: 2

models:
  - name: stg_weather
    columns:
      - name: staging_id
        tests:
          - unique
          - not_null
      - name: city_name
        tests:
          - not_null
      - name: data_source
        tests:
          - not_null
          - accepted_values:
              arguments:
                values: ['live_api', 'lkg_snapshot']

  - name: mart_regional_weather_summary
    columns:
      - name: city_name
        tests:
          - not_null
      - name: forecast_date
        tests:
          - not_null
      - name: forecast_intervals
        tests:
          - not_null

  - name: mart_forecast_drift
    columns:
      - name: city_id
        tests:
          - not_null
          - relationships:
              arguments:
                to: source('weather_raw', 'dim_cities')
                field: city_id
      - name: time_id
        tests:
          - not_null
          - relationships:
              arguments:
                to: source('weather_raw', 'dim_time')
                field: time_id
      - name: revision_number
        tests:
          - not_null

snapshots:
  - name: snap_weather_forecasts
    columns:
      - name: dbt_scd_id
        tests:
          - unique
          - not_null
      - name: city_id
        tests:
          - not_null
      - name: time_id
        tests:
          - not_null
EOF

echo "=== 3. Verifying dbt database connection ==="
"${DBT_BIN}" debug --project-dir "${PROJECT_DIR}" --profiles-dir "${PROFILES_DIR}"

echo "=== 4. Executing dbt SCD2 snapshots ==="
"${DBT_BIN}" snapshot --project-dir "${PROJECT_DIR}" --profiles-dir "${PROFILES_DIR}"

echo "=== 5. Building dbt staging views and analytical marts ==="
"${DBT_BIN}" run --project-dir "${PROJECT_DIR}" --profiles-dir "${PROFILES_DIR}"

echo "=== 6. Running dbt schema and referential integrity tests ==="
"${DBT_BIN}" test --project-dir "${PROJECT_DIR}" --profiles-dir "${PROFILES_DIR}"

echo "=== Completed: All dbt snapshots, models, and tests passed! ==="
