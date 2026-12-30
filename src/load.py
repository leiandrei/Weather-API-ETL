from dataclasses import dataclass, field
import os
from pathlib import Path
from typing import Any, Dict, List, Tuple, Optional
from dotenv import load_dotenv
import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
from src.utils.logger import logger

load_dotenv()

SCHEMA_PATH = Path(__file__).resolve().parents[1] / "sql" / "weather.sql"
STAR_SCHEMA_PATH = Path(__file__).resolve().parents[1] / "sql" / "star_schema.sql"

FACT_COLUMNS = [
    "city_id", "time_id", "risk_profile_id",
    "temperature", "feels_like", "min_temp",
    "max_temp", "heat_index_delta", "diurnal_temp_spread",
    "dew_point_c", "pressure", "humidity", "sea_level",
    "ground_level", "pressure_diff_hpa", "wind_speed",
    "wind_speed_kph"]


@dataclass
class DatabaseConfig:
    host: str = field(default_factory=lambda: os.getenv("WAREHOUSE_HOST", ""))
    port: int = field(default_factory=lambda: int(os.getenv("WAREHOUSE_PORT", "5432")))
    database: str = field(default_factory=lambda: os.getenv("WAREHOUSE_DB", ""))
    user: str = field(default_factory=lambda: os.getenv("WAREHOUSE_USER", ""))
    password: str = field(default_factory=lambda: os.getenv("WAREHOUSE_PASSWORD", ""))
    table_name: str = field(default_factory=lambda: os.getenv("WAREHOUSE_TABLE", ""))

    def __post_init__(self) -> None:
        missing = [
            name
            for name, value in {
                "WAREHOUSE_HOST": self.host,
                "WAREHOUSE_DB": self.database,
                "WAREHOUSE_USER": self.user,
                "WAREHOUSE_PASSWORD": self.password,
                "WAREHOUSE_TABLE": self.table_name,
            }.items()
            if not value
        ]
        if missing:
            raise ValueError(
                f"Missing required database environment variables: {', '.join(missing)}"
            )


def load_to_csv(output_path: str, transformed_data: pd.DataFrame) -> None:
    if transformed_data.empty:
        raise ValueError("Cannot save an empty DataFrame to CSV.")

    file_path = Path(output_path)
    file_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = file_path.with_suffix(f"{file_path.suffix}.tmp")

    transformed_data.to_csv(tmp_path, index=False)
    tmp_path.replace(file_path)
    logger.info(f"Saved {len(transformed_data)} rows to {file_path}.")


def load_to_postgres(
    db_config: DatabaseConfig,
    df: pd.DataFrame,
    schema_path: Optional[Path] = None,
) -> int:
    if df.empty:
        raise ValueError("Cannot load an empty DataFrame to PostgreSQL.")

    ddl_sql: Optional[str] = None
    if schema_path is not None:
        ddl_file = Path(schema_path)
        if not ddl_file.exists():
            raise FileNotFoundError(f"Schema DDL file not found: {ddl_file}")
        ddl_sql = ddl_file.read_text(encoding="utf-8")

    include_lineage = {"data_source", "dag_run_id"}.issubset(df.columns)

    base_columns = [
        "cities",
        "latitude",
        "longitude",
        "forecast_time",
        "temperature",
        "feels_like",
        "min_temp",
        "max_temp",
        "pressure",
        "humidity",
        "wind_speed",
        "sea_level",
        "ground_level",
        "island_group",
        "region",
        "heat_index_delta",
        "diurnal_temp_spread",
        "heat_risk_category",
        "dew_point_c",
        "pressure_diff_hpa",
        "est_elevation_m",
        "wind_speed_kph",
        "wind_category",
    ]
    columns = base_columns + (["data_source", "dag_run_id"] if include_lineage else [])
    column_list = ",\n            ".join(columns)

    insert_sql = f"""
        INSERT INTO {db_config.table_name} (
            {column_list}
        )
        VALUES %s;
    """

    records: List[Tuple[object, ...]] = []
    for _, row in df.iterrows():
        base_values: Tuple[object, ...] = (
            row["cities"],
            float(row["latitude"]),
            float(row["longitude"]),
            row["forecast_time"],
            float(row["temperature"]),
            float(row["feels_like"]),
            float(row["min_temp"]),
            float(row["max_temp"]),
            int(row["pressure"]),
            int(row["humidity"]),
            float(row["wind_speed"]),
            int(row["sea_level"]),
            int(row["ground_level"]),
            row["island_group"],
            row["region"],
            float(row["heat_index_delta"]),
            float(row["diurnal_temp_spread"]),
            row["heat_risk_category"],
            float(row["dew_point_c"]),
            int(row["pressure_diff_hpa"]),
            float(row["est_elevation_m"]),
            float(row["wind_speed_kph"]),
            row["wind_category"],
        )
        if include_lineage:
            records.append(
                base_values + (str(row["data_source"]), str(row["dag_run_id"]))
            )
        else:
            records.append(base_values)

    conn = None
    try:
        conn = psycopg2.connect(
            host=db_config.host,
            port=db_config.port,
            dbname=db_config.database,
            user=db_config.user,
            password=db_config.password,
        )
        with conn:
            with conn.cursor() as cursor:
                if ddl_sql:
                    cursor.execute(ddl_sql)
                execute_values(cursor, insert_sql, records)
        logger.info(
            f"Loaded {len(records)} records into '{db_config.table_name}'."
        )
        return len(records)
    except psycopg2.Error as exc:
        logger.error(f"Database error loading weather data: {exc}")
        raise
    finally:
        if conn is not None:
            conn.close()

def _get_time_of_day_bucket(hour: int) -> str:
    if 5 <= hour < 12:
        return "Morning"
    if 12 <= hour < 17:
        return "Afternoon"
    if 17 <= hour < 21:
        return "Evening"
    return "Night"


def _build_time_dimension(df: pd.DataFrame) -> pd.DataFrame:
    unique_timestamps = pd.to_datetime(df["forecast_time"].unique())
    records: List[Dict[str, Any]] = []

    for ts in unique_timestamps:
        day_of_week = int(ts.dayofweek)
        hour = int(ts.hour)
        records.append(
            {
                "forecast_time": ts.strftime("%Y-%m-%d %H:%M:%S"),
                "forecast_date": ts.date(),
                "forecast_hour": hour,
                "day_of_week": day_of_week,
                "day_name": ts.strftime("%A"),
                "time_of_day_bucket": _get_time_of_day_bucket(hour),
                "is_weekend": day_of_week >= 5,
            }
        )

    return pd.DataFrame(records)


def _upsert_dim_cities(cursor: Any, df: pd.DataFrame) -> Dict[str, int]:
    city_cols = ["cities", "latitude", "longitude", "island_group", "region", "est_elevation_m"]
    cities_df = df[city_cols].drop_duplicates(subset=["cities"])
    records = [tuple(row) for row in cities_df.itertuples(index=False, name=None)]

    execute_values(
        cursor,
        """
        INSERT INTO dim_cities (city_name, latitude, longitude, island_group, region, est_elevation_m)
        VALUES %s
        ON CONFLICT (city_name) DO UPDATE SET
            latitude = EXCLUDED.latitude,
            longitude = EXCLUDED.longitude,
            island_group = EXCLUDED.island_group,
            region = EXCLUDED.region,
            est_elevation_m = EXCLUDED.est_elevation_m;
        """,
        records,
    )

    cursor.execute("SELECT city_name, city_id FROM dim_cities;")
    return dict(cursor.fetchall())


def _upsert_dim_time(cursor: Any, df: pd.DataFrame) -> Dict[str, int]:
    time_df = _build_time_dimension(df)
    records = [tuple(row) for row in time_df.itertuples(index=False, name=None)]

    execute_values(
        cursor,
        """
        INSERT INTO dim_time (
            forecast_time, forecast_date, forecast_hour,
            day_of_week, day_name, time_of_day_bucket, is_weekend
        )
        VALUES %s
        ON CONFLICT (forecast_time) DO NOTHING;
        """,
        records,
    )

    cursor.execute("SELECT TO_CHAR(forecast_time, 'YYYY-MM-DD HH24:MI:SS'), time_id FROM dim_time;")
    return dict(cursor.fetchall())


def _upsert_dim_weather_classification(cursor: Any, df: pd.DataFrame) -> Dict[Tuple[str, str], int]:
    class_df = df[["heat_risk_category", "wind_category"]].drop_duplicates()
    records = [tuple(row) for row in class_df.itertuples(index=False, name=None)]

    execute_values(
        cursor,
        """
        INSERT INTO dim_weather_classification (heat_risk_category, wind_category)
        VALUES %s
        ON CONFLICT (heat_risk_category, wind_category) DO NOTHING;
        """,
        records,
    )

    cursor.execute(
        "SELECT heat_risk_category, wind_category, risk_profile_id FROM dim_weather_classification;"
    )
    return {(row[0], row[1]): row[2] for row in cursor.fetchall()}


def load_to_star_schema(
    config: DatabaseConfig,
    transformed_data: pd.DataFrame,
    star_schema_path: Path = STAR_SCHEMA_PATH,
) -> None:
    if {"cities", "forecast_time"}.issubset(transformed_data.columns):
        transformed_data = transformed_data.drop_duplicates(subset=["cities", "forecast_time"], keep="last").reset_index(drop=True)
    if transformed_data.empty:
        raise ValueError("Cannot load an empty DataFrame to the star schema.")

    if not star_schema_path.exists():
        raise FileNotFoundError(f"Star schema DDL file not found: {star_schema_path}")

    ddl_script = star_schema_path.read_text(encoding="utf-8")

    conn = None
    try:
        conn = psycopg2.connect(
            host=config.host,
            port=config.port,
            dbname=config.database,
            user=config.user,
            password=config.password,
        )
        with conn:
            with conn.cursor() as cursor:
                cursor.execute(ddl_script)

                city_map = _upsert_dim_cities(cursor, transformed_data)
                time_map = _upsert_dim_time(cursor, transformed_data)
                risk_map = _upsert_dim_weather_classification(cursor, transformed_data)

                fact_df = transformed_data.copy()
                formatted_times = pd.to_datetime(fact_df["forecast_time"]).dt.strftime(
                    "%Y-%m-%d %H:%M:%S"
                )
                fact_df["city_id"] = fact_df["cities"].map(city_map)
                fact_df["time_id"] = formatted_times.map(time_map)
                fact_df["risk_profile_id"] = [
                    risk_map[(heat, wind)]
                    for heat, wind in zip(fact_df["heat_risk_category"], fact_df["wind_category"])
                ]

                if fact_df[["city_id", "time_id", "risk_profile_id"]].isna().any().any():
                    raise ValueError("Failed to resolve foreign key mappings for fact table load.")

                int_columns = [
                    "pressure",
                    "humidity",
                    "sea_level",
                    "ground_level",
                    "pressure_diff_hpa",
                ]
                for col in int_columns:
                    if col in fact_df.columns:
                        fact_df[col] = fact_df[col].astype(int)

                fact_records = [
                    tuple(row) for row in fact_df[FACT_COLUMNS].itertuples(index=False, name=None)
                ]

                execute_values(
                    cursor,
                    """
                    INSERT INTO fact_weather_forecasts (
                        city_id, time_id, risk_profile_id,
                        temperature, feels_like, min_temp, max_temp,
                        heat_index_delta, diurnal_temp_spread, dew_point_c,
                        pressure, humidity, sea_level, ground_level,
                        pressure_diff_hpa, wind_speed, wind_speed_kph
                    )
                    VALUES %s
                    ON CONFLICT (city_id, time_id) DO UPDATE SET
                        risk_profile_id = EXCLUDED.risk_profile_id,
                        temperature = EXCLUDED.temperature,
                        feels_like = EXCLUDED.feels_like,
                        min_temp = EXCLUDED.min_temp,
                        max_temp = EXCLUDED.max_temp,
                        heat_index_delta = EXCLUDED.heat_index_delta,
                        diurnal_temp_spread = EXCLUDED.diurnal_temp_spread,
                        dew_point_c = EXCLUDED.dew_point_c,
                        pressure = EXCLUDED.pressure,
                        humidity = EXCLUDED.humidity,
                        sea_level = EXCLUDED.sea_level,
                        ground_level = EXCLUDED.ground_level,
                        pressure_diff_hpa = EXCLUDED.pressure_diff_hpa,
                        wind_speed = EXCLUDED.wind_speed,
                        wind_speed_kph = EXCLUDED.wind_speed_kph,
                        loaded_at = CURRENT_TIMESTAMP;
                    """,
                    fact_records,
                    page_size=560,
                )

        logger.info(
            f"Upserted {len(fact_records)} rows into fact_weather_forecasts "
            f"({len(city_map)} cities, {len(time_map)} timestamps, {len(risk_map)} risk profiles)."
        )
    except psycopg2.Error as exc:
        logger.error(f"Star schema load failed: {exc}")
        raise
    finally:
        if conn is not None:
            conn.close()