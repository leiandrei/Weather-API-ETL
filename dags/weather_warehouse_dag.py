from datetime import datetime, timedelta
import os
from pathlib import Path
from typing import Any, Dict
from airflow import DAG
from airflow.datasets import Dataset
from airflow.operators.python import PythonOperator
from dotenv import load_dotenv
import pandas as pd
import psycopg2
from src.load import DatabaseConfig, load_to_csv, load_to_star_schema
from src.utils.logger import logger
from src.utils.alerts import task_failure_callback

BASE_DIR = Path(__file__).resolve().parents[1]
STAGING_SNAPSHOT_PATH = BASE_DIR / "data" / "processed" / "staging_snapshot.csv"
STAR_SCHEMA_PATH = BASE_DIR / "sql" / "star_schema.sql"
EXPECTED_BATCH_SIZE = 560

load_dotenv(BASE_DIR / ".env")

DB_CONNECTION_STRING = os.getenv("DB_CONNECTION_STRING")
if not DB_CONNECTION_STRING:
    raise ValueError("DB_CONNECTION_STRING is missing from environment variables.")

WEATHER_STAGING_DATASET = Dataset("postgres://postgres-weather:5432/weather_db/public/weather")

DEFAULT_ARGS: Dict[str, Any] = {
    "owner": "lei",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(seconds=10),
    "execution_timeout": timedelta(minutes=2),
    "on_failure_callback": task_failure_callback,
}

STAGING_COLUMNS = [
    "cities", "latitude", "longitude", "forecast_time",
    "temperature", "feels_like", "min_temp", "max_temp",
    "pressure", "humidity", "wind_speed", "sea_level",
    "ground_level", "island_group", "region", "heat_index_delta",
    "diurnal_temp_spread", "heat_risk_category",
    "dew_point_c", "pressure_diff_hpa",
    "est_elevation_m", "wind_speed_kph",
    "wind_category",
]


def fetch_staging_weather(
    config: DatabaseConfig,
    batch_limit: int = EXPECTED_BATCH_SIZE,
) -> pd.DataFrame:
    col_names = ", ".join(STAGING_COLUMNS)
    query = f"""
        SELECT {col_names}
        FROM (
            SELECT ctid, {col_names}
            FROM {config.table_name}
            ORDER BY ctid DESC
            LIMIT %s
        ) recent_batch
        ORDER BY ctid ASC;
    """

    conn = None
    try:
        conn = psycopg2.connect(
            host=config.host,
            port=config.port,
            dbname=config.database,
            user=config.user,
            password=config.password,
        )
        with conn.cursor() as cursor:
            cursor.execute(query, (batch_limit,))
            rows = cursor.fetchall()
    except psycopg2.Error as exc:
        logger.error(f"Failed to query staging table '{config.table_name}': {exc}")
        raise
    finally:
        if conn is not None:
            conn.close()

    if not rows:
        raise ValueError(f"No records found in staging table '{config.table_name}'.")

    return pd.DataFrame(rows, columns=STAGING_COLUMNS)


def extract_staging_task(**context: Any) -> str:
    config = DatabaseConfig()
    df = fetch_staging_weather(config)
    output_path = str(STAGING_SNAPSHOT_PATH)
    load_to_csv(output_path, df)
    logger.info(f"Extracted {len(df)} staging rows for warehouse load.")
    return output_path


def load_warehouse_task(**context: Any) -> None:
    ti = context.get("ti")
    snapshot_path = (
        ti.xcom_pull(task_ids="extract_staging_weather")
        if ti is not None
        else str(STAGING_SNAPSHOT_PATH)
    )
    if not snapshot_path:
        snapshot_path = str(STAGING_SNAPSHOT_PATH)

    df = pd.read_csv(snapshot_path)
    config = DatabaseConfig()
    load_to_star_schema(config, df, star_schema_path=STAR_SCHEMA_PATH)


default_args: Dict[str, Any] = {
    "owner": "leiadmin",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(minutes=3),
}

with DAG(
    dag_id="weather_warehouse_star_schema",
    default_args=default_args,
    description="Populates dimensional star schema tables from the operational weather staging table",
    schedule=[WEATHER_STAGING_DATASET],
    start_date=datetime(2026, 11, 29),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=10),
    tags=["warehouse", "star-schema", "postgres"],
) as dag:
    extract_staging = PythonOperator(
        task_id="extract_staging_weather",
        python_callable=extract_staging_task,
    )

    load_star_schema = PythonOperator(
        task_id="load_to_star_schema",
        python_callable=load_warehouse_task,
    )

    extract_staging >> load_star_schema