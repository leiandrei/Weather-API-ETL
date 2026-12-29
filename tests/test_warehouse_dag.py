from unittest.mock import MagicMock, patch
import pandas as pd
import pytest

pytest.importorskip("airflow.datasets")

from dags.weather_warehouse_dag import (
    STAGING_COLUMNS,
    WEATHER_STAGING_DATASET,
    dag,
    extract_staging_task,
    fetch_staging_weather,
    load_warehouse_task,
)
from src.load import DatabaseConfig
from src.transform import transform_weather_data


@pytest.fixture
def warehouse_db_config() -> DatabaseConfig:
    return DatabaseConfig(
        host="localhost",
        port=5432,
        database="weather_db",
        user="postgres",
        password="secret",
        table_name="weather",
    )


def test_warehouse_dag_structure_and_schedule() -> None:
    assert dag.dag_id == "weather_warehouse_star_schema"
    assert dag.catchup is False
    assert type(dag.timetable).__name__ == "DatasetTriggeredTimetable"
    assert dag.timetable.summary == "Dataset"

    triggered_datasets = dict(dag.timetable.dataset_condition.iter_datasets()).values()
    assert WEATHER_STAGING_DATASET in triggered_datasets
    assert set(dag.task_ids) == {
        "extract_staging_weather",
        "load_to_star_schema",
        "sync_fact_lineage_and_horizon",
        "dbt_snapshot_forecasts",
        "dbt_run_marts",
        "dbt_test_warehouse",
        "archive_staging_to_parquet",
    }

    extract_task = dag.get_task("extract_staging_weather")
    load_task = dag.get_task("load_to_star_schema")
    assert load_task.task_id in extract_task.downstream_task_ids


@patch("dags.weather_warehouse_dag.psycopg2.connect")
def test_fetch_staging_weather_returns_dataframe(
    mock_connect: MagicMock,
    warehouse_db_config: DatabaseConfig,
    sample_raw_df: pd.DataFrame,
) -> None:
    transformed = transform_weather_data(sample_raw_df)[STAGING_COLUMNS]
    mock_rows = [tuple(row) for row in transformed.itertuples(index=False, name=None)]

    mock_conn = MagicMock()
    mock_cursor = MagicMock()
    mock_connect.return_value = mock_conn
    mock_conn.cursor.return_value.__enter__.return_value = mock_cursor
    mock_cursor.fetchall.return_value = mock_rows

    result = fetch_staging_weather(warehouse_db_config, batch_limit=560)

    assert len(result) == 2
    assert list(result.columns) == STAGING_COLUMNS
    mock_cursor.execute.assert_called_once()
    assert mock_cursor.execute.call_args[0][1] == (560,)
    mock_conn.close.assert_called_once()


@patch("dags.weather_warehouse_dag.psycopg2.connect")
def test_fetch_staging_weather_raises_when_empty(
    mock_connect: MagicMock,
    warehouse_db_config: DatabaseConfig,
) -> None:
    mock_conn = MagicMock()
    mock_cursor = MagicMock()
    mock_connect.return_value = mock_conn
    mock_conn.cursor.return_value.__enter__.return_value = mock_cursor
    mock_cursor.fetchall.return_value = []

    with pytest.raises(ValueError, match="No records found in staging table"):
        fetch_staging_weather(warehouse_db_config)

    mock_conn.close.assert_called_once()


@patch("dags.weather_warehouse_dag.load_to_csv")
@patch("dags.weather_warehouse_dag.fetch_staging_weather")
@patch("dags.weather_warehouse_dag.DatabaseConfig")
def test_extract_staging_task_persists_snapshot(
    mock_config_cls: MagicMock,
    mock_fetch: MagicMock,
    mock_load_csv: MagicMock,
    sample_raw_df: pd.DataFrame,
) -> None:
    transformed = transform_weather_data(sample_raw_df)[STAGING_COLUMNS]
    mock_fetch.return_value = transformed

    output_path = extract_staging_task()

    assert output_path.endswith("staging_snapshot.csv")
    mock_load_csv.assert_called_once_with(output_path, transformed)


@patch("dags.weather_warehouse_dag.load_to_star_schema")
@patch("dags.weather_warehouse_dag.DatabaseConfig")
def test_load_warehouse_task_reads_xcom_and_loads_star_schema(
    mock_config_cls: MagicMock,
    mock_load_star: MagicMock,
    sample_raw_df: pd.DataFrame,
    tmp_path,
) -> None:
    transformed = transform_weather_data(sample_raw_df)[STAGING_COLUMNS]
    snapshot_file = tmp_path / "staging_snapshot.csv"
    transformed.to_csv(snapshot_file, index=False)

    mock_ti = MagicMock()
    mock_ti.xcom_pull.return_value = str(snapshot_file)

    load_warehouse_task(ti=mock_ti)

    mock_ti.xcom_pull.assert_called_once_with(task_ids="extract_staging_weather")
    mock_load_star.assert_called_once()
    loaded_df = mock_load_star.call_args[0][1]
    assert len(loaded_df) == 2