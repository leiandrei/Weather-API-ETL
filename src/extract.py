from dotenv import load_dotenv
from src.utils.logger import logger
from dataclasses import dataclass, field
from typing import List, Tuple
import pandas as pd
import requests
import os

load_dotenv()

API_KEY = os.getenv("API_KEY")

BASE_URL = "https://api.openweathermap.org/data/2.5/forecast"

CITIES = [
    ("Manila", 14.5995, 120.9842),
    ("Quezon City", 14.6760, 121.0437),
    ("Cebu City", 10.3157, 123.8854),
    ("Davao City", 7.1907, 125.4553),
    ("Baguio", 16.4023, 120.5960),
    ("Caloocan", 14.6507, 120.9676),
    ("Makati", 14.5547, 121.0244),
    ("Taguig", 14.5176, 121.0509),
    ("Pasig", 14.5764, 121.0851),
    ("Iloilo City", 10.7202, 122.5621),
    ("Bacolod", 10.6765, 122.9509),
    ("Cagayan de Oro", 8.4542, 124.6319),
    ("Zamboanga City", 6.9214, 122.0790),
    ("General Santos", 6.1164, 125.1716),
]


@dataclass()
class Credentials:
    key: str
    url: str
    cities: List[Tuple[str, float, float]] = field(default_factory=list)
    timeout: int = 10


def extract_cities(configuration: Credentials) -> pd.DataFrame:
    logger.info("Extracting cities from OpenWeatherMap API...")

    weather_data = []

    for city, lat, lon in configuration.cities:
        parameters = {
            "lat": lat,
            "lon": lon,
            "appid": configuration.key,
            "units": "metric",
        }

        try:
            response = requests.get(
                configuration.url,
                params=parameters,
                timeout=configuration.timeout,
            )

            response.raise_for_status()
            data = response.json()

            for entry in data["list"]:
                weather_data.append({
                    "city": city,
                    "lat": lat,
                    "lon": lon,
                    "forecast_time": entry["dt_txt"],
                    "temperature": entry["main"]["temp"],
                    "feels_like": entry["main"]["feels_like"],
                    "temp_min": entry["main"]["temp_min"],
                    "temp_max": entry["main"]["temp_max"],
                    "pressure": entry["main"]["pressure"],
                    "humidity": entry["main"]["humidity"],
                    "wind_speed": entry["wind"]["speed"],
                    "sea_level": entry["main"].get("sea_level"),
                    "ground_level": entry["main"].get("grnd_level"),
                })

            logger.info(f"Data pulled successfully from: {city}")

        except requests.exceptions.RequestException as e:
            logger.error(f"API request failed for {city}: {e}")

        except (KeyError, ValueError, IndexError) as e:
            logger.error(f"Invalid API response for {city}: {e}")

    logger.info("Loading extracted data into DataFrame")

    return pd.DataFrame(weather_data)


def main():
    logger.info("Orchestrating the extraction..")
    try:
        config = Credentials(
            key=API_KEY,
            url=BASE_URL,
            cities=CITIES,
        )

        if not API_KEY:
            raise ValueError("API_KEY not found in environment variables")

        df = extract_cities(config)
        print("\n")
        print(df.head())
        print(f"\nTotal rows extracted: {len(df)}")

    except Exception as e:
        raise Exception(f"Unexpected Error Occurred: {e}")


if __name__ == "__main__":
    main()