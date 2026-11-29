import pandas as pd
import pytest

@pytest.fixture
def sample_api_payload() -> dict:
    return {
        "list": [
            {
                "dt_txt": "2026-11-29 12:00:00",
                "main": {
                    "temp": 30.0,
                    "feels_like": 34.5,
                    "temp_min": 28.0,
                    "temp_max": 32.0,
                    "pressure": 1012,
                    "humidity": 75,
                    "sea_level": 1012,
                    "grnd_level": 1008,
                },
                "wind": {"speed": 5.0},
            },
            {
                "dt_txt": "2026-11-29 15:00:00",
                "main": {
                    "temp": 29.0,
                    "feels_like": 33.0,
                    "temp_min": 27.5,
                    "temp_max": 30.5,
                    "pressure": 1010,
                    "humidity": 80,
                },
                "wind": {"speed": 3.0},
            },
        ]
    }


@pytest.fixture
def sample_raw_df() -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "city": "Manila",
                "lat": 14.5995,
                "lon": 120.9842,
                "forecast_time": "2026-11-29 12:00:00",
                "temperature": 30.0,
                "feels_like": 34.5,
                "temp_min": 28.0,
                "temp_max": 32.0,
                "pressure": 1012,
                "humidity": 75,
                "wind_speed": 5.0,
                "sea_level": 1012,
                "ground_level": 1008,
            },
            {
                "city": "Baguio",
                "lat": 16.4023,
                "lon": 120.5960,
                "forecast_time": "2026-11-29 12:00:00",
                "temperature": 18.0,
                "feels_like": 17.5,
                "temp_min": 15.0,
                "temp_max": 20.0,
                "pressure": 1015,
                "humidity": 85,
                "wind_speed": 2.0,
                "sea_level": None,
                "ground_level": None,
            },
        ]
    )