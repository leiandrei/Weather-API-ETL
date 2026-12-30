from datetime import datetime, timedelta
import os
from pathlib import Path
import re
import sys
from typing import Any, Dict, Set
from airflow import DAG
from airflow.datasets import Dataset
from airflow.operators.python import PythonOperator
from dotenv import load_dotenv
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

load_dotenv(PROJECT_ROOT / ".env")

from src.extract import API_KEY, BASE_URL, CITIES, Credentials, extract_cities
from src.load import DatabaseConfig, load_to_csv, load_to_postgres
from src.transform import transform_weather_data
from src.utils.alerts import send_alert_notification, task_failure_callback
from src.utils.logger import logger
from src.warehouse_modeling import attach_lineage_metadata

WEATHER_STAGING_DATASET = Dataset("postgres://postgres-weather:5432/weather_db/public/weather")
ALLOW_CACHE_FALLBACK = os.getenv("ALLOW_CACHE_FALLBACK", "true").lower() == "true"

EXPECTED_INTERVALS_PER_CITY = 40
REQUIRED_RAW_COLUMNS = {
    "city",
    "lat",
    "lon",
    "forecast_time",
    "temperature",
    "feels_like",
    "temp_min",
    "temp_max",
    "pressure",
    "humidity",
    "wind_speed",
    "sea_level",
    "ground_level",
}

DEFAULT_ARGS: Dict[str, Any] = {
    "owner": "lei",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(seconds=10),
    "execution_timeout": timedelta(minutes=2),
    "on_failure_callback": task_failure_callback,
}


def _try_last_known_good_snapshot(raw_path: Path, expected_cities: Set[str]) -> bool:
    if not ALLOW_CACHE_FALLBACK or not raw_path.exists():
        return False

    snapshot_df = pd.read_csv(raw_path)
    if snapshot_df.empty or "city" not in snapshot_df.columns:
        return False

    snapshot_cities = set(snapshot_df["city"].dropna().unique())
    return expected_cities == snapshot_cities


def extract_weather_data(**context: Any) -> str:
    if not API_KEY:
        raise ValueError("API_KEY is missing from environment variables.")

    raw_dir = PROJECT_ROOT / "data" / "raw"
    raw_dir.mkdir(parents=True, exist_ok=True)
    raw_path = raw_dir / "raw_weather.csv"

    ti = context.get("ti")
    run_id = str(context.get("run_id") or "manual_run")
    safe_run_id = re.sub(r"[^a-zA-Z0-9_-]", "_", run_id)
    checkpoint_path = raw_dir / f".checkpoint_{safe_run_id}.csv"

    cached_df = pd.DataFrame()
    if checkpoint_path.exists():
        cached_df = pd.read_csv(checkpoint_path)
        logger.info(
            f"Resuming from checkpoint with {cached_df['city'].nunique()} cities already fetched."
        )

    fetched_city_names = (
        set(cached_df["city"].dropna().unique()) if not cached_df.empty else set()
    )
    remaining_cities = [city for city in CITIES if city[0] not in fetched_city_names]

    new_df = pd.DataFrame()
    if remaining_cities:
        config = Credentials(
            key=API_KEY,
            url=BASE_URL,
            cities=remaining_cities,
        )
        new_df = extract_cities(config)

    expected_cities = {city[0] for city in CITIES}
    frames = [df for df in (cached_df, new_df) if not df.empty]

    if not frames:
        if _try_last_known_good_snapshot(raw_path, expected_cities):
            if ti is not None:
                ti.xcom_push(key="data_source", value="lkg_snapshot")
            send_alert_notification(
                title="Weather ETL Using Last-Known-Good Snapshot",
                message="Live OpenWeatherMap API unreachable; using cached raw_weather.csv.",
                severity="WARNING",
                metadata={"run_id": run_id, "snapshot_path": str(raw_path)},
            )
            return str(raw_path)
        raise ValueError("Extraction failed: No weather records retrieved from API.")

    combined_df = pd.concat(frames, ignore_index=True).drop_duplicates(
        subset=["city", "forecast_time"], keep="last"
    )

    actual_cities = set(combined_df["city"].dropna().unique())
    if expected_cities != actual_cities:
        if _try_last_known_good_snapshot(raw_path, expected_cities):
            if checkpoint_path.exists():
                checkpoint_path.unlink()
            if ti is not None:
                ti.xcom_push(key="data_source", value="lkg_snapshot")
            send_alert_notification(
                title="Weather ETL Using Last-Known-Good Snapshot",
                message=(
                    f"Live API incomplete ({len(actual_cities)}/{len(expected_cities)} cities); "
                    "using cached raw_weather.csv."
                ),
                severity="WARNING",
                metadata={"run_id": run_id, "snapshot_path": str(raw_path)},
            )
            return str(raw_path)

        load_to_csv(str(checkpoint_path), combined_df)
        missing_cities = sorted(expected_cities - actual_cities)
        raise ValueError(
            f"Extraction incomplete: Missing weather records for {missing_cities}. "
            f"Checkpointed {len(actual_cities)}/{len(expected_cities)} cities."
        )

    load_to_csv(str(raw_path), combined_df)
    if checkpoint_path.exists():
        checkpoint_path.unlink()

    if ti is not None:
        ti.xcom_push(key="data_source", value="live_api")

    logger.info(f"Extract task completed: {raw_path}")
    return str(raw_path)


def validate_raw_data(raw_path: str) -> str:
    df = pd.read_csv(raw_path)
    if df.empty:
        raise ValueError("Validation failed: Extracted DataFrame is empty.")

    missing_columns = REQUIRED_RAW_COLUMNS - set(df.columns)
    if missing_columns:
        raise ValueError(f"Validation failed: Missing required columns {sorted(missing_columns)}.")

    expected_cities = {city[0] for city in CITIES}
    actual_cities = set(df["city"].dropna().unique())
    if expected_cities != actual_cities:
        raise ValueError(
            f"Validation failed: Expected cities {expected_cities}, got {actual_cities}."
        )

    if df.duplicated(subset=["city", "forecast_time"]).any():
        raise ValueError("Validation failed: Duplicate city forecast records detected.")

    if df.isnull().any().any():
        raise ValueError("Validation failed: Missing values detected in extracted data.")

    expected_rows = len(CITIES) * EXPECTED_INTERVALS_PER_CITY
    if len(df) != expected_rows:
        raise ValueError(
            f"Validation failed: Expected {expected_rows} forecast rows, got {len(df)}."
        )

    if not df["temperature"].between(-10.0, 55.0).all():
        raise ValueError("Validation failed: Temperature out of valid bounds [-10, 55] C.")

    if not df["humidity"].between(0, 100).all():
        raise ValueError("Validation failed: Humidity out of valid bounds [0, 100]%.")

    if not df["pressure"].between(850, 1100).all():
        raise ValueError("Validation failed: Pressure out of valid bounds [850, 1100] hPa.")

    if (df["wind_speed"] < 0).any():
        raise ValueError("Validation failed: Negative wind_speed detected.")

    logger.info(f"Validation task passed all data quality checks ({len(df)} rows).")
    return raw_path


def transform_data(validated_path: str) -> str:
    raw_df = pd.read_csv(validated_path)
    transformed_df = transform_weather_data(raw_df)
    processed_path = PROJECT_ROOT / "data" / "processed" / "clean_data.csv"
    load_to_csv(str(processed_path), transformed_df)
    logger.info(f"Transform task completed: {processed_path}")
    return str(processed_path)


def load_data(processed_path: str, **context: Any) -> None:
    processed_df = pd.read_csv(processed_path)
    ti = context.get("ti")
    data_source = (
        ti.xcom_pull(task_ids="extract_weather_data", key="data_source")
        if ti is not None
        else None
    ) or "live_api"
    dag_run_id = str(context.get("run_id") or "manual_run")

    enriched_df = attach_lineage_metadata(
        processed_df,
        data_source=str(data_source),
        dag_run_id=dag_run_id,
    )
    db_config = DatabaseConfig()
    load_to_postgres(db_config, enriched_df)
    logger.info(
        f"Load task completed successfully (source={data_source}, run_id={dag_run_id})."
    )


with DAG(
    dag_id="weather_etl_pipeline",
    default_args=DEFAULT_ARGS,
    schedule="@hourly",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=5),
    tags=["weather", "etl"],
) as dag:
    extract_task = PythonOperator(
        task_id="extract_weather_data",
        python_callable=extract_weather_data,
    )

    validate_task = PythonOperator(
        task_id="validate_raw_data",
        python_callable=validate_raw_data,
        op_kwargs={
            "raw_path": "{{ ti.xcom_pull(task_ids='extract_weather_data') }}",
        },
    )

    transform_task = PythonOperator(
        task_id="transform_weather_data",
        python_callable=transform_data,
        op_kwargs={
            "validated_path": "{{ ti.xcom_pull(task_ids='validate_raw_data') }}",
        },
    )

    load_task = PythonOperator(
        task_id="load_to_postgres",
        python_callable=load_data,
        op_kwargs={
            "processed_path": "{{ ti.xcom_pull(task_ids='transform_weather_data') }}",
        },
        outlets=[WEATHER_STAGING_DATASET],
    )

    extract_task >> validate_task >> transform_task >> load_task