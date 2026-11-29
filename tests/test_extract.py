from unittest.mock import MagicMock, patch
import pandas as pd
import requests
from src.extract import Credentials, extract_cities


@patch("src.extract.requests.get")
def test_extract_cities_success(mock_get, sample_api_payload):
    mock_response = MagicMock()
    mock_response.json.return_value = sample_api_payload
    mock_response.raise_for_status.return_value = None
    mock_get.return_value = mock_response

    config = Credentials(
        key="dummy_key",
        url="https://api.openweathermap.org/data/2.5/forecast",
        cities=[("Manila", 14.5995, 120.9842), ("Cebu City", 10.3157, 123.8854)],
    )

    df = extract_cities(config)

    assert len(df) == 4
    assert list(df["city"].unique()) == ["Manila", "Cebu City"]
    assert "forecast_time" in df.columns
    assert df.loc[0, "temperature"] == 30.0
    assert pd.isna(df.loc[1, "sea_level"])


@patch("src.extract.requests.get")
def test_extract_cities_handles_request_exception(mock_get):
    mock_get.side_effect = requests.exceptions.Timeout("Connection timed out")

    config = Credentials(
        key="dummy_key",
        url="https://api.openweathermap.org/data/2.5/forecast",
        cities=[("Manila", 14.5995, 120.9842)],
    )

    df = extract_cities(config)

    assert df.empty


@patch("src.extract.requests.get")
def test_extract_cities_handles_malformed_payload(mock_get):
    mock_response = MagicMock()
    mock_response.json.return_value = {"unexpected_key": []}
    mock_response.raise_for_status.return_value = None
    mock_get.return_value = mock_response

    config = Credentials(
        key="dummy_key",
        url="https://api.openweathermap.org/data/2.5/forecast",
        cities=[("Manila", 14.5995, 120.9842)],
    )

    df = extract_cities(config)

    assert df.empty