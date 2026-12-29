from datetime import datetime, timedelta
import os
from pathlib import Path
from typing import Any, Dict
from airflow import DAG
from airflow.datasets import Dataset
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from dotenv import load_dotenv
import pandas as pd
import psycopg2
from src.load import DatabaseConfig, load_to_csv, load_to_star_schema
from src.utils.alerts import task_failure_callback
from src.utils.logger import logger
from src.warehouse_modeling import (
    archive_staging_to_parquet,
    sync_fact_lineage_and_horizon,
)

BASE_DIR = Path(__file__).resolve().parents[1]
STAGING_SNAPSHOT_PATH = BASE_DIR / "data" / "processed" / "staging_snapshot.csv"
STAR_SCHEMA_PATH = BASE_DIR / "sql" / "star_schema.sql"
ARCHIVE_DIR = BASE_DIR / "data" / "archive"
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


def sync_lineage_task(**context: Any) -> None:
    config = DatabaseConfig()
    sync_fact_lineage_and_horizon(db_config=config, dag_run_id=None)


def archive_staging_task(**context: Any) -> None:
    config = DatabaseConfig()
    archive_staging_to_parquet(
        db_config=config,
        archive_dir=ARCHIVE_DIR,
        retention_days=None,
    )


default_args: Dict[str, Any] = {
    "owner": "leiadmin",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(minutes=3),
    "on_failure_callback": task_failure_callback,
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
    dbt_env = {
        **os.environ,
        "WAREHOUSE_HOST": "postgres-weather",
        "WAREHOUSE_PORT": "5432",
    }

    extract_staging = PythonOperator(
        task_id="extract_staging_weather",
        python_callable=extract_staging_task,
    )

    load_star_schema = PythonOperator(
        task_id="load_to_star_schema",
        python_callable=load_warehouse_task,
    )

    sync_lineage = PythonOperator(
        task_id="sync_fact_lineage_and_horizon",
        python_callable=sync_lineage_task,
    )

    dbt_snapshot = BashOperator(
        task_id="dbt_snapshot_forecasts",
        bash_command=(
            "/home/airflow/dbt_venv/bin/dbt snapshot "
            "--project-dir /opt/airflow/weather_warehouse "
            "--profiles-dir /opt/airflow/weather_warehouse"
        ),
        env=dbt_env,
    )

    dbt_run = BashOperator(
        task_id="dbt_run_marts",
        bash_command=(
            "/home/airflow/dbt_venv/bin/dbt run "
            "--project-dir /opt/airflow/weather_warehouse "
            "--profiles-dir /opt/airflow/weather_warehouse"
        ),
        env=dbt_env,
    )

    dbt_test = BashOperator(
        task_id="dbt_test_warehouse",
        bash_command=(
            "/home/airflow/dbt_venv/bin/dbt test "
            "--project-dir /opt/airflow/weather_warehouse "
            "--profiles-dir /opt/airflow/weather_warehouse"
        ),
        env=dbt_env,
    )

    archive_staging = PythonOperator(
        task_id="archive_staging_to_parquet",
        python_callable=archive_staging_task,
    )

    (
        extract_staging
        >> load_star_schema
        >> sync_lineage
        >> dbt_snapshot
        >> dbt_run
        >> dbt_test
        >> archive_staging
    )