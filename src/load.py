from dataclasses import dataclass, field
import os
from pathlib import Path
from dotenv import load_dotenv
import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
from src.utils.logger import logger

load_dotenv()

SCHEMA_PATH = Path(__file__).resolve().parents[1] / "sql" / "weather.sql"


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

    transformed_data.to_csv(file_path, index=False)
    logger.info(f"Saved {len(transformed_data)} rows to {file_path}.")


def load_to_postgres(config: DatabaseConfig, transformed_data: pd.DataFrame) -> None:
    if transformed_data.empty:
        raise ValueError("Cannot load an empty DataFrame to PostgreSQL.")

    ddl_script = SCHEMA_PATH.read_text(encoding="utf-8")
    columns = list(transformed_data.columns)
    col_names = ", ".join(columns)
    insert_query = f"INSERT INTO {config.table_name} ({col_names}) VALUES %s"
    records = [tuple(row) for row in transformed_data.itertuples(index=False, name=None)]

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
                execute_values(cursor, insert_query, records)
        logger.info(f"Loaded {len(records)} rows into PostgreSQL table '{config.table_name}'.")
    except psycopg2.Error as exc:
        logger.error(f"PostgreSQL load failed: {exc}")
        raise
    finally:
        if conn is not None:
            conn.close()