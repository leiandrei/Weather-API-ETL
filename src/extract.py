import concurrent.futures
from dataclasses import dataclass, field
import os
import random
import time
from typing import Dict, List, Optional, Tuple, Union
from dotenv import load_dotenv
import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from src.utils.logger import logger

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

_DEFAULT_REQUESTS_GET = requests.get


@dataclass()
class Credentials:
    key: str
    url: str
    cities: List[Tuple[str, float, float]] = field(default_factory=list)
    timeout: Union[Tuple[float, float], float] = (3.0, 5.0)
    max_retries: int = 2
    retry_delay: float = 0.3
    max_workers: int = 14


def _create_pooled_session(pool_size: int) -> requests.Session:
    session = requests.Session()
    adapter = HTTPAdapter(
        pool_connections=pool_size,
        pool_maxsize=pool_size,
        max_retries=0,
    )
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


def _fetch_city_weather(
    city_info: Tuple[str, float, float],
    configuration: Credentials,
    session: Optional[requests.Session] = None,
) -> List[Dict[str, object]]:
    city, lat, lon = city_info
    parameters = {
        "lat": lat,
        "lon": lon,
        "appid": configuration.key,
        "units": "metric",
    }

    use_session = session is not None and requests.get is _DEFAULT_REQUESTS_GET

    for attempt in range(configuration.max_retries):
        try:
            if use_session:
                try:
                    response = session.get(
                        configuration.url,
                        params=parameters,
                        timeout=configuration.timeout,
                    )
                except requests.exceptions.RequestException:
                    if configuration.url.startswith("https://"):
                        http_url = configuration.url.replace("https://", "http://", 1)
                        response = session.get(
                            http_url,
                            params=parameters,
                            timeout=configuration.timeout,
                        )
                    else:
                        raise
            else:
                response = requests.get(
                    configuration.url,
                    params=parameters,
                    timeout=configuration.timeout,
                )

            response.raise_for_status()
            data = response.json()

            records: List[Dict[str, object]] = []
            for entry in data["list"]:
                records.append({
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
            return records

        except requests.exceptions.RequestException as e:
            if attempt < configuration.max_retries - 1:
                jitter = random.uniform(0.05, 0.2)
                wait_seconds = configuration.retry_delay * (1.5 ** attempt) + jitter
                logger.warning(
                    f"API request failed for {city} (attempt {attempt + 1}/{configuration.max_retries}): {e}. "
                    f"Retrying in {wait_seconds:.2f}s..."
                )
                time.sleep(wait_seconds)
            else:
                logger.error(
                    f"API request failed for {city} after {configuration.max_retries} attempts: {e}"
                )

        except (KeyError, ValueError, IndexError) as e:
            logger.error(f"Invalid API response for {city}: {e}")
            break

    return []


def extract_cities(configuration: Credentials) -> pd.DataFrame:
    logger.info("Extracting cities from OpenWeatherMap API...")

    if not configuration.cities:
        return pd.DataFrame()

    worker_count = min(configuration.max_workers, len(configuration.cities))
    session = _create_pooled_session(worker_count)

    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=worker_count) as executor:
            city_batches = executor.map(
                lambda city_info: _fetch_city_weather(city_info, configuration, session),
                configuration.cities,
            )
            weather_data = [record for batch in city_batches for record in batch]
    finally:
        session.close()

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