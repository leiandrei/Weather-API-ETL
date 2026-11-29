from typing import Dict, Tuple
import numpy as np
import pandas as pd
from src.utils.logger import logger


def standardize_schema(df: pd.DataFrame) -> pd.DataFrame:
    logger.info("Standardizing data schema...")

    cleaned = df.copy()
    cleaned["city"] = cleaned["city"].astype(str).str.strip()

    if "forecast_time" in cleaned.columns:
        cleaned["forecast_time"] = pd.to_datetime(cleaned["forecast_time"]).dt.strftime(
            "%Y-%m-%d %H:%M:%S"
        )

    float_cols = ["lat", "lon", "temperature", "feels_like", "temp_min", "temp_max", "wind_speed"]
    for col in float_cols:
        cleaned[col] = pd.to_numeric(cleaned[col], errors="coerce").astype("float64")

    cleaned["pressure"] = pd.to_numeric(cleaned["pressure"], errors="coerce").astype("int64")
    cleaned["humidity"] = pd.to_numeric(cleaned["humidity"], errors="coerce").astype("int64")

    for col in ["sea_level", "ground_level"]:
        cleaned[col] = (
            pd.to_numeric(cleaned[col], errors="coerce")
            .fillna(cleaned["pressure"])
            .astype("int64")
        )

    cleaned = cleaned.rename(
        columns={
            "city": "cities",
            "lat": "latitude",
            "lon": "longitude",
            "temp_min": "min_temp",
            "temp_max": "max_temp",
        }
    )

    return cleaned


def location_metadata(df: pd.DataFrame) -> pd.DataFrame:
    loc_metadata = df.copy()

    city_metadata: Dict[str, Tuple[str, str]] = {
        "Manila": ("Luzon", "NCR"),
        "Quezon City": ("Luzon", "NCR"),
        "Caloocan": ("Luzon", "NCR"),
        "Makati": ("Luzon", "NCR"),
        "Taguig": ("Luzon", "NCR"),
        "Pasig": ("Luzon", "NCR"),
        "Baguio": ("Luzon", "CAR"),
        "Iloilo City": ("Visayas", "Western Visayas"),
        "Bacolod": ("Visayas", "Western Visayas"),
        "Cebu City": ("Visayas", "Central Visayas"),
        "Zamboanga City": ("Mindanao", "Zamboanga Peninsula"),
        "Cagayan de Oro": ("Mindanao", "Northern Mindanao"),
        "Davao City": ("Mindanao", "Davao Region"),
        "General Santos": ("Mindanao", "SOCCSKSARGEN"),
    }

    loc_metadata["island_group"] = loc_metadata["cities"].map(
        lambda c: city_metadata.get(c, ("Unknown", "Unknown"))[0]
    )
    loc_metadata["region"] = loc_metadata["cities"].map(
        lambda c: city_metadata.get(c, ("Unknown", "Unknown"))[1]
    )

    return loc_metadata


def engineer_weather_features(df: pd.DataFrame) -> pd.DataFrame:
    featured = df.copy()

    featured["heat_index_delta"] = featured["feels_like"] - featured["temperature"]
    featured["diurnal_temp_spread"] = featured["max_temp"] - featured["min_temp"]

    featured["heat_risk_category"] = pd.cut(
        featured["feels_like"],
        bins=[-np.inf, 27.0, 32.0, 41.0, 51.0, np.inf],
        labels=["Normal", "Caution", "Extreme Caution", "Danger", "Extreme Danger"],
        right=False,
    ).astype(str)

    alpha = (17.625 * featured["temperature"]) / (243.04 + featured["temperature"]) + np.log(
        featured["humidity"] / 100.0
    )
    featured["dew_point_c"] = (243.04 * alpha) / (17.625 - alpha)

    featured["pressure_diff_hpa"] = featured["sea_level"] - featured["ground_level"]
    pressure_ratio = (featured["ground_level"] / featured["sea_level"]).clip(lower=0.1)
    featured["est_elevation_m"] = (44330.0 * (1.0 - np.power(pressure_ratio, 1.0 / 5.255))).clip(
        lower=0.0
    )

    featured["wind_speed_kph"] = featured["wind_speed"] * 3.6
    featured["wind_category"] = pd.cut(
        featured["wind_speed_kph"],
        bins=[-np.inf, 1.0, 11.0, 28.0, 49.0, np.inf],
        labels=["Calm", "Light Breeze", "Moderate Breeze", "Strong Breeze", "Gale"],
        right=False,
    ).astype(str)

    round_cols = [
        "heat_index_delta",
        "diurnal_temp_spread",
        "dew_point_c",
        "est_elevation_m",
        "wind_speed_kph",
    ]
    featured[round_cols] = featured[round_cols].round(2)

    return featured


def transform_weather_data(df: pd.DataFrame) -> pd.DataFrame:
    logger.info("Starting weather data transformation...")

    transformed = (
        df.pipe(standardize_schema)
        .pipe(location_metadata)
        .pipe(engineer_weather_features)
    )

    logger.info(f"Transformation complete: {len(transformed)} rows, {len(transformed.columns)} columns.")

    return transformed