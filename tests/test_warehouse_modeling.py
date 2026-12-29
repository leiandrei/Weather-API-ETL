from pathlib import Path
from unittest.mock import MagicMock, patch
import pandas as pd
from src.load import DatabaseConfig, load_to_postgres
from src.transform import transform_weather_data
from src.warehouse_modeling import (
    archive_staging_to_parquet,
    attach_lineage_metadata,
    sync_fact_lineage_and_horizon,
)


def test_attach_lineage_metadata_adds_columns() -> None:
    df = pd.DataFrame({"city": ["Manila", "Cebu"], "temperature": [30.2, 29.1]})
    enriched = attach_lineage_metadata(
        df,
        data_source="lkg_snapshot",
        dag_run_id="manual__2026-12-29T13:00:00",
    )
    assert "data_source" in enriched.columns
    assert "dag_run_id" in enriched.columns
    assert (enriched["data_source"] == "lkg_snapshot").all()
    assert (enriched["dag_run_id"] == "manual__2026-12-29T13:00:00").all()


@patch("src.load.execute_values")
@patch("src.load.psycopg2.connect")
def test_load_to_postgres_includes_lineage_columns_when_present(
    mock_connect: MagicMock,
    mock_execute_values: MagicMock,
) -> None:
    mock_conn = MagicMock()
    mock_cursor = MagicMock()
    mock_connect.return_value = mock_conn
    mock_conn.__enter__.return_value = mock_conn
    mock_conn.cursor.return_value.__enter__.return_value = mock_cursor

    raw_df = pd.DataFrame(
        [
            {
                "city": "Manila",
                "lat": 14.5995,
                "lon": 120.9842,
                "forecast_time": "2026-12-29 12:00:00",
                "temperature": 30.0,
                "feels_like": 34.5,
                "temp_min": 28.0,
                "temp_max": 32.0,
                "pressure": 1010,
                "humidity": 75,
                "wind_speed": 3.5,
                "sea_level": 1010,
                "ground_level": 1008,
            }
        ]
    )
    transformed = transform_weather_data(raw_df)
    enriched = attach_lineage_metadata(
        transformed,
        data_source="live_api",
        dag_run_id="scheduled__2026-12-29T12:00:00",
    )
    db_config = DatabaseConfig(
        host="localhost",
        port=5432,
        database="weather_db",
        user="postgres",
        password="secret",
        table_name="weather",
    )

    load_to_postgres(db_config, enriched)

    inserted_records = mock_execute_values.call_args[0][2]
    assert len(inserted_records[0]) == 25
    assert inserted_records[0][-2:] == ("live_api", "scheduled__2026-12-29T12:00:00")
    mock_conn.close.assert_called_once()


@patch("src.warehouse_modeling.psycopg2.connect")
def test_sync_fact_lineage_and_horizon_executes_update(mock_connect: MagicMock) -> None:
    mock_conn = MagicMock()
    mock_cursor = MagicMock()
    mock_cursor.rowcount = 560
    mock_conn.__enter__.return_value = mock_conn
    mock_cursor.__enter__.return_value = mock_cursor
    mock_conn.cursor.return_value = mock_cursor
    mock_connect.return_value = mock_conn

    updated = sync_fact_lineage_and_horizon(
        db_config=DatabaseConfig(
            host="localhost",
            port=5432,
            database="weather_db",
            user="postgres",
            password="secret",
            table_name="weather",
        ),
        dag_run_id="manual__2026-12-29T13:00:00",
    )

    assert updated == 560
    mock_cursor.execute.assert_called_once()
    mock_conn.close.assert_called_once()


@patch("src.warehouse_modeling.pd.read_sql_query")
@patch("src.warehouse_modeling.psycopg2.connect")
def test_archive_staging_to_parquet_exports_monthly_files(
    mock_connect: MagicMock,
    mock_read_sql: MagicMock,
    tmp_path: Path,
) -> None:
    mock_conn = MagicMock()
    mock_cursor = MagicMock()
    mock_conn.__enter__.return_value = mock_conn
    mock_cursor.__enter__.return_value = mock_cursor
    mock_conn.cursor.return_value = mock_cursor
    mock_connect.return_value = mock_conn

    mock_read_sql.return_value = pd.DataFrame(
        {
            "id": [1, 2, 3],
            "cities": ["Manila", "Manila", "Cebu"],
            "temperature": [29.0, 30.0, 28.5],
            "loaded_at": [
                "2026-11-29 11:08:20+00:00",
                "2026-12-05 03:19:37+00:00",
                "2026-12-29 03:20:57+00:00",
            ],
        }
    )

    result = archive_staging_to_parquet(
        db_config=DatabaseConfig(
            host="localhost",
            port=5432,
            database="weather_db",
            user="postgres",
            password="secret",
            table_name="weather",
        ),
        archive_dir=tmp_path,
        retention_days=None,
    )

    assert result == {"2026-11": 1, "2026-12": 2}
    assert (tmp_path / "weather_2026-11.parquet").exists()
    assert (tmp_path / "weather_2026-12.parquet").exists()
    mock_conn.close.assert_called_once()