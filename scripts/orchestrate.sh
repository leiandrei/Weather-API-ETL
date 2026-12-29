set -euo pipefail

export MSYS_NO_PATHCONV=1

if [[ -f ".env" ]]; then
    eval "$(python -c "import shlex; from dotenv import dotenv_values; vals = dotenv_values('.env'); keys = ('WAREHOUSE_USER', 'WAREHOUSE_DB'); print('\n'.join(f'export {k}={shlex.quote(vals[k])}' for k in keys if vals.get(k)))" | tr -d '\r')"
fi

DB_USER="${WAREHOUSE_USER:-postgres}"
DB_NAME="${WAREHOUSE_DB:-weather_db}"
ETL_RUN_ID="manual__$(date -u +%Y-%m-%dT%H:%M:%SZ)"

get_latest_wh_run() {
    docker compose exec -T airflow-scheduler airflow dags list-runs -d weather_warehouse_star_schema -o json 2>/dev/null \
        | python -c "import json, sys; raw = sys.stdin.read(); idx = raw.find('['); runs = json.loads(raw[idx:]) if idx != -1 else []; print(f\"{runs[0]['run_id']}|{runs[0]['state']}\" if runs else 'none|none')" \
        | tr -d '\r'
}

echo "=== 1. Starting Docker Compose stack ==="
docker compose up -d --wait

echo "=== 2. Unpausing DAGs and recording baseline warehouse run ==="
docker compose exec -T airflow-scheduler airflow dags unpause weather_etl_pipeline >/dev/null
docker compose exec -T airflow-scheduler airflow dags unpause weather_warehouse_star_schema >/dev/null

BASELINE_WH=$(get_latest_wh_run)
BASELINE_WH_ID="${BASELINE_WH%%|*}"

echo "=== 3. Triggering weather_etl_pipeline (${ETL_RUN_ID}) ==="
docker compose exec -T airflow-scheduler airflow dags trigger weather_etl_pipeline --run-id "${ETL_RUN_ID}" >/dev/null

echo "=== 4. Waiting for weather_etl_pipeline to complete ==="
while true; do
    ETL_STATE=$(docker compose exec -T airflow-scheduler airflow dags state weather_etl_pipeline "${ETL_RUN_ID}" 2>/dev/null | tail -n 1 | tr -d '\r' | xargs)
    echo "  weather_etl_pipeline: ${ETL_STATE}"
    if [[ "${ETL_STATE}" == "success" ]]; then
        break
    elif [[ "${ETL_STATE}" == "failed" ]]; then
        echo "ERROR: weather_etl_pipeline failed." >&2
        exit 1
    fi
    sleep 5
done

echo "=== 5. Waiting for dataset-triggered weather_warehouse_star_schema to complete ==="
WH_COMPLETED=false
for _ in $(seq 1 48); do
    CURRENT_WH=$(get_latest_wh_run)
    CURRENT_WH_ID="${CURRENT_WH%%|*}"
    CURRENT_WH_STATE="${CURRENT_WH##*|}"

    if [[ "${CURRENT_WH_ID}" != "${BASELINE_WH_ID}" && "${CURRENT_WH_ID}" != "none" ]]; then
        echo "  weather_warehouse_star_schema (${CURRENT_WH_ID}): ${CURRENT_WH_STATE}"
        if [[ "${CURRENT_WH_STATE}" == "success" ]]; then
            WH_COMPLETED=true
            break
        elif [[ "${CURRENT_WH_STATE}" == "failed" ]]; then
            echo "ERROR: weather_warehouse_star_schema failed." >&2
            exit 1
        fi
    else
        echo "  waiting for dataset trigger..."
    fi
    sleep 5
done

if [[ "${WH_COMPLETED}" != "true" ]]; then
    echo "ERROR: Timed out waiting for weather_warehouse_star_schema to finish." >&2
    exit 1
fi

echo "=== 6. Checking main weather_db tables ==="
docker compose exec -T postgres-weather psql -U "${DB_USER}" -d "${DB_NAME}" -c \
    "SELECT (SELECT COUNT(*) FROM weather) AS staging_rows, (SELECT COUNT(*) FROM dim_cities) AS dim_cities, (SELECT COUNT(*) FROM dim_time) AS dim_time, (SELECT COUNT(*) FROM dim_weather_classification) AS dim_classifications, (SELECT COUNT(*) FROM fact_weather_forecasts) AS fact_rows;"

docker compose exec -T postgres-weather psql -U "${DB_USER}" -d "${DB_NAME}" -c "
SELECT data_source, dag_run_id, COUNT(*) AS row_count, MIN(forecast_horizon_hours) AS min_horizon_hr, MAX(forecast_horizon_hours) AS max_horizon_hr
FROM fact_weather_forecasts
GROUP BY data_source, dag_run_id;
"

echo "=== 7. Checking analytics marts, snapshots, and partitions ==="
docker compose exec -T postgres-weather psql -U "${DB_USER}" -d "${DB_NAME}" -c "
SELECT
    (SELECT COUNT(*) FROM weather_archive_partitioned) AS archived_rows,
    (SELECT COUNT(*) FROM snapshots.snap_weather_forecasts) AS snapshot_rows,
    (SELECT COUNT(*) FROM analytics.mart_regional_weather_summary) AS regional_mart_rows,
    (SELECT COUNT(*) FROM analytics.mart_forecast_drift) AS drift_mart_rows;
"

docker compose exec -T postgres-weather psql -U "${DB_USER}" -d "${DB_NAME}" -c "
SELECT data_source, dag_run_id, COUNT(*)
FROM weather
GROUP BY data_source, dag_run_id;
"

docker compose exec -T postgres-weather psql -U "${DB_USER}" -d "${DB_NAME}" -c "
SELECT city_name, island_group, forecast_date, avg_temperature_c, peak_feels_like_c, elevated_heat_intervals
FROM analytics.mart_regional_weather_summary
ORDER BY peak_feels_like_c DESC
LIMIT 10;
"

echo "=== 8. Saving historical staging data to CSV ==="
mkdir -p data/processed
docker compose exec -T postgres-weather psql -U "${DB_USER}" -d "${DB_NAME}" \
    -c "\copy (SELECT * FROM weather ORDER BY id) TO STDOUT WITH (FORMAT csv, HEADER true)" \
    > data/processed/weather_history_full.csv

echo "=== 9. Ending orchestration ==="
docker compose down