from pathlib import Path
from unittest.mock import MagicMock, patch
import pandas as pd
import psycopg2
import pytest
from src.load import (
    DatabaseConfig,
    _build_time_dimension,
    load_to_csv,
    load_to_postgres,
    load_to_star_schema,
)
from src.transform import transform_weather_data


@pytest.fixture
def db_config() -> DatabaseConfig:
    return DatabaseConfig(
        host="localhost",
        port=5432,
        database="weather_db",
        user="postgres",
        password="secret",
        table_name="weather",
    )


def test_database_config_initializes_with_valid_values(db_config: DatabaseConfig) -> None:
    assert db_config.host == "localhost"
    assert db_config.port == 5432
    assert db_config.database == "weather_db"
    assert db_config.table_name == "weather"


def test_database_config_raises_on_missing_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for var in [
        "WAREHOUSE_HOST",
        "WAREHOUSE_DB",
        "WAREHOUSE_USER",
        "WAREHOUSE_PASSWORD",
        "WAREHOUSE_TABLE",
    ]:
        monkeypatch.delenv(var, raising=False)

    with pytest.raises(ValueError, match="Missing required database environment variables"):
        DatabaseConfig()


def test_load_to_csv_writes_file(tmp_path: Path, sample_raw_df: pd.DataFrame) -> None:
    output_file = tmp_path / "processed" / "clean_data.csv"
    load_to_csv(str(output_file), sample_raw_df)

    assert output_file.exists()
    reloaded = pd.read_csv(output_file)
    assert len(reloaded) == len(sample_raw_df)


def test_load_to_csv_raises_on_empty_dataframe(tmp_path: Path) -> None:
    output_file = tmp_path / "processed" / "empty.csv"
    with pytest.raises(ValueError, match="empty DataFrame"):
        load_to_csv(str(output_file), pd.DataFrame())


@patch("src.load.execute_values")
@patch("src.load.psycopg2.connect")
def test_load_to_postgres_executes_ddl_and_batch_insert(
    mock_connect: MagicMock,
    mock_execute_values: MagicMock,
    db_config: DatabaseConfig,
    sample_raw_df: pd.DataFrame,
    tmp_path: Path,
) -> None:
    mock_conn = MagicMock()
    mock_cursor = MagicMock()
    mock_connect.return_value = mock_conn
    mock_conn.__enter__.return_value = mock_conn
    mock_conn.cursor.return_value.__enter__.return_value = mock_cursor

    schema_file = tmp_path / "weather.sql"
    schema_file.write_text("CREATE TABLE IF NOT EXISTS weather (cities TEXT);", encoding="utf-8")

    transformed = transform_weather_data(sample_raw_df)
    load_to_postgres(db_config, transformed, schema_path=schema_file)

    mock_cursor.execute.assert_called_once_with(
        "CREATE TABLE IF NOT EXISTS weather (cities TEXT);"
    )
    mock_execute_values.assert_called_once()
    inserted_records = mock_execute_values.call_args[0][2]
    assert len(inserted_records) == 2
    assert len(inserted_records[0]) == 23
    mock_conn.close.assert_called_once()


def test_load_to_postgres_raises_on_empty_dataframe(db_config: DatabaseConfig) -> None:
    with pytest.raises(ValueError, match="empty DataFrame"):
        load_to_postgres(db_config, pd.DataFrame())


@patch("src.load.psycopg2.connect")
def test_load_to_postgres_closes_connection_on_db_error(
    mock_connect: MagicMock,
    db_config: DatabaseConfig,
    sample_raw_df: pd.DataFrame,
    tmp_path: Path,
) -> None:
    mock_conn = MagicMock()
    mock_connect.return_value = mock_conn
    mock_conn.__enter__.side_effect = psycopg2.OperationalError("Connection refused")

    schema_file = tmp_path / "weather.sql"
    schema_file.write_text("CREATE TABLE IF NOT EXISTS weather (cities TEXT);", encoding="utf-8")

    transformed = transform_weather_data(sample_raw_df)
    with pytest.raises(psycopg2.OperationalError, match="Connection refused"):
        load_to_postgres(db_config, transformed, schema_path=schema_file)

    mock_conn.close.assert_called_once()


def test_build_time_dimension_extracts_calendar_attributes() -> None:
    df = pd.DataFrame(
        {
            "forecast_time": [
                "2026-11-29 06:00:00",
                "2026-11-29 15:00:00",
                "2026-11-30 18:00:00",
                "2026-11-30 23:00:00",
            ]
        }
    )

    time_dim = _build_time_dimension(df)

    assert len(time_dim) == 4
    assert list(time_dim["time_of_day_bucket"]) == ["Morning", "Afternoon", "Evening", "Night"]
    assert list(time_dim["day_name"]) == ["Sunday", "Sunday", "Monday", "Monday"]
    assert list(time_dim["is_weekend"]) == [True, True, False, False]


@patch("src.load.execute_values")
@patch("src.load.psycopg2.connect")
def test_load_to_star_schema_upserts_dimensions_and_facts(
    mock_connect: MagicMock,
    mock_execute_values: MagicMock,
    db_config: DatabaseConfig,
    sample_raw_df: pd.DataFrame,
    tmp_path: Path,
) -> None:
    mock_conn = MagicMock()
    mock_cursor = MagicMock()
    mock_connect.return_value = mock_conn
    mock_conn.__enter__.return_value = mock_conn
    mock_conn.cursor.return_value.__enter__.return_value = mock_cursor

    mock_cursor.fetchall.side_effect = [
        [("Manila", 1), ("Baguio", 2)],
        [("2026-11-29 12:00:00", 10)],
        [
            ("Extreme Caution", "Moderate Breeze", 100),
            ("Normal", "Light Breeze", 101),
        ],
    ]

    star_schema_file = tmp_path / "star_schema.sql"
    star_schema_file.write_text("-- star schema ddl", encoding="utf-8")

    transformed = transform_weather_data(sample_raw_df)
    load_to_star_schema(db_config, transformed, star_schema_path=star_schema_file)

    assert mock_execute_values.call_count == 4
    fact_records = mock_execute_values.call_args_list[3][0][2]
    assert len(fact_records) == 2
    assert len(fact_records[0]) == 17
    assert fact_records[0][:3] == (1, 10, 100)
    assert fact_records[1][:3] == (2, 10, 101)
    mock_conn.close.assert_called_once()


def test_load_to_star_schema_raises_when_ddl_missing(
    db_config: DatabaseConfig,
    sample_raw_df: pd.DataFrame,
    tmp_path: Path,
) -> None:
    transformed = transform_weather_data(sample_raw_df)
    missing_path = tmp_path / "non_existent_star_schema.sql"

    with pytest.raises(FileNotFoundError, match="Star schema DDL file not found"):
        load_to_star_schema(db_config, transformed, star_schema_path=missing_path)