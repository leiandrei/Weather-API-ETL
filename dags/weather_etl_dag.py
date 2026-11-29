from datetime import datetime, timedelta
from pathlib import Path
import sys
from typing import Any, Dict
import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.extract import API_KEY, BASE_URL, CITIES, Credentials, extract_cities
from src.load import DatabaseConfig, load_to_csv, load_to_postgres
from src.transform import transform_weather_data
from src.utils.logger import logger

DEFAULT_ARGS: Dict[str, Any] = {
    "owner": "lei",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}


def extract_weather_data() -> str:
    if not API_KEY:
        raise ValueError("API_KEY is missing from environment variables.")

    config = Credentials(
        key=API_KEY,
        url=BASE_URL,
        cities=CITIES,
    )

    raw_df = extract_cities(config)
    raw_path = PROJECT_ROOT / "data" / "raw" / "raw_weather.csv"

    load_to_csv(str(raw_path), raw_df)
    logger.info(f"Extract task completed: {raw_path}")
    return str(raw_path)


def validate_raw_data(raw_path: str) -> str:
    df = pd.read_csv(raw_path)
    if df.empty:
        raise ValueError("Validation failed: Extracted DataFrame is empty.")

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

    logger.info("Validation task passed all data quality checks.")
    return raw_path


def transform_data(validated_path: str) -> str:
    raw_df = pd.read_csv(validated_path)
    transformed_df = transform_weather_data(raw_df)
    processed_path = PROJECT_ROOT / "data" / "processed" / "clean_data.csv"
    load_to_csv(str(processed_path), transformed_df)
    logger.info(f"Transform task completed: {processed_path}")
    return str(processed_path)


def load_data(processed_path: str) -> None:
    processed_df = pd.read_csv(processed_path)
    db_config = DatabaseConfig()
    load_to_postgres(db_config, processed_df)
    logger.info("Load task completed successfully.")


with DAG(
    dag_id="weather_etl_pipeline",
    default_args=DEFAULT_ARGS,
    schedule="@hourly",
    start_date=datetime(2026, 1, 1),
    catchup=False,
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
    )

    extract_task >> validate_task >> transform_task >> load_task