from pathlib import Path
from unittest.mock import MagicMock, patch
import pandas as pd
import pytest

pytest.importorskip("airflow.datasets")

from dags.weather_etl_dag import (
    WEATHER_STAGING_DATASET,
    dag,
    extract_weather_data,
    load_data,
    transform_data,
    validate_raw_data,
)
from src.extract import CITIES
from src.transform import transform_weather_data


def _build_full_14_city_df() -> pd.DataFrame:
    timestamps = pd.date_range("2026-11-29 12:00:00", periods=40, freq="3h").strftime(
        "%Y-%m-%d %H:%M:%S"
    )
    rows = [
        {
            "city": city_name,
            "lat": lat,
            "lon": lon,
            "forecast_time": ts,
            "temperature": 30.0,
            "feels_like": 33.5,
            "temp_min": 28.0,
            "temp_max": 32.0,
            "pressure": 1012,
            "humidity": 75,
            "wind_speed": 4.5,
            "sea_level": 1012,
            "ground_level": 1008,
        }
        for city_name, lat, lon in CITIES
        for ts in timestamps
    ]
    return pd.DataFrame(rows)


def test_etl_dag_structure_schedule_and_outlets() -> None:
    assert dag.dag_id == "weather_etl_pipeline"
    assert dag.schedule_interval == "@hourly"
    assert dag.catchup is False
    assert dag.max_active_runs == 1
    assert set(dag.task_ids) == {
        "extract_weather_data",
        "validate_raw_data",
        "transform_weather_data",
        "load_to_postgres",
    }

    extract_task = dag.get_task("extract_weather_data")
    validate_task = dag.get_task("validate_raw_data")
    transform_task = dag.get_task("transform_weather_data")
    load_task = dag.get_task("load_to_postgres")

    assert validate_task.task_id in extract_task.downstream_task_ids
    assert transform_task.task_id in validate_task.downstream_task_ids
    assert load_task.task_id in transform_task.downstream_task_ids
    assert load_task.outlets == [WEATHER_STAGING_DATASET]


@patch("dags.weather_etl_dag.load_to_csv")
@patch("dags.weather_etl_dag.extract_cities")
@patch("dags.weather_etl_dag.API_KEY", "dummy_test_key")
def test_extract_weather_data_success(
    mock_extract: MagicMock,
    mock_load_csv: MagicMock,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("dags.weather_etl_dag.PROJECT_ROOT", tmp_path)
    full_df = _build_full_14_city_df()
    mock_extract.return_value = full_df

    result_path = extract_weather_data()

    assert result_path.endswith("raw_weather.csv")
    mock_extract.assert_called_once()
    mock_load_csv.assert_called_once()
    saved_path, saved_df = mock_load_csv.call_args[0]
    assert saved_path == result_path
    pd.testing.assert_frame_equal(saved_df, full_df)


@patch("dags.weather_etl_dag.API_KEY", "")
def test_extract_weather_data_raises_when_api_key_missing() -> None:
    with pytest.raises(ValueError, match="API_KEY is missing"):
        extract_weather_data()


def test_validate_raw_data_passes_with_all_14_cities(tmp_path: Path) -> None:
    valid_df = _build_full_14_city_df()
    raw_file = tmp_path / "raw_weather.csv"
    valid_df.to_csv(raw_file, index=False)

    validated_path = validate_raw_data(str(raw_file))

    assert validated_path == str(raw_file)


def test_validate_raw_data_raises_on_empty_csv(tmp_path: Path) -> None:
    empty_df = pd.DataFrame(columns=["city", "forecast_time"])
    raw_file = tmp_path / "empty_raw.csv"
    empty_df.to_csv(raw_file, index=False)

    with pytest.raises(ValueError, match="Extracted DataFrame is empty"):
        validate_raw_data(str(raw_file))


def test_validate_raw_data_raises_on_missing_cities(
    tmp_path: Path,
    sample_raw_df: pd.DataFrame,
) -> None:
    raw_file = tmp_path / "partial_cities.csv"
    sample_raw_df.to_csv(raw_file, index=False)

    with pytest.raises(ValueError, match="Expected cities"):
        validate_raw_data(str(raw_file))


def test_validate_raw_data_raises_on_duplicate_records(tmp_path: Path) -> None:
    valid_df = _build_full_14_city_df()
    duplicated_df = pd.concat([valid_df, valid_df.iloc[[0]]], ignore_index=True)
    raw_file = tmp_path / "duplicated_raw.csv"
    duplicated_df.to_csv(raw_file, index=False)

    with pytest.raises(ValueError, match="Duplicate city forecast records"):
        validate_raw_data(str(raw_file))


def test_validate_raw_data_raises_on_null_values(tmp_path: Path) -> None:
    valid_df = _build_full_14_city_df()
    valid_df.loc[0, "temperature"] = None
    raw_file = tmp_path / "null_raw.csv"
    valid_df.to_csv(raw_file, index=False)

    with pytest.raises(ValueError, match="Missing values detected"):
        validate_raw_data(str(raw_file))


def test_validate_raw_data_raises_on_out_of_bounds_temperature(tmp_path: Path) -> None:
    valid_df = _build_full_14_city_df()
    valid_df.loc[0, "temperature"] = 99.5
    raw_file = tmp_path / "bad_temp.csv"
    valid_df.to_csv(raw_file, index=False)

    with pytest.raises(ValueError, match="Temperature out of valid bounds"):
        validate_raw_data(str(raw_file))


def test_validate_raw_data_raises_on_out_of_bounds_humidity(tmp_path: Path) -> None:
    valid_df = _build_full_14_city_df()
    valid_df.loc[0, "humidity"] = 140
    raw_file = tmp_path / "bad_humidity.csv"
    valid_df.to_csv(raw_file, index=False)

    with pytest.raises(ValueError, match="Humidity out of valid bounds"):
        validate_raw_data(str(raw_file))


@patch("dags.weather_etl_dag.load_to_csv")
def test_transform_data_task_produces_23_columns(
    mock_load_csv: MagicMock,
    tmp_path: Path,
    sample_raw_df: pd.DataFrame,
) -> None:
    raw_file = tmp_path / "raw_weather.csv"
    sample_raw_df.to_csv(raw_file, index=False)

    processed_path = transform_data(str(raw_file))

    assert processed_path.endswith("clean_data.csv")
    mock_load_csv.assert_called_once()
    saved_df = mock_load_csv.call_args[0][1]
    assert len(saved_df) == 2
    assert len(saved_df.columns) == 23


@patch("dags.weather_etl_dag.load_to_postgres")
@patch("dags.weather_etl_dag.DatabaseConfig")
def test_load_data_task_calls_postgres_loader(
    mock_db_config: MagicMock,
    mock_load_postgres: MagicMock,
    tmp_path: Path,
    sample_raw_df: pd.DataFrame,
) -> None:
    transformed_df = transform_weather_data(sample_raw_df)
    clean_file = tmp_path / "clean_data.csv"
    transformed_df.to_csv(clean_file, index=False)

    load_data(str(clean_file))

    mock_db_config.assert_called_once()
    mock_load_postgres.assert_called_once()
    loaded_df = mock_load_postgres.call_args[0][1]
    assert len(loaded_df) == 2