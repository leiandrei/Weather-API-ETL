from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, Optional
import pandas as pd
import psycopg2
from src.load import DatabaseConfig
from src.utils.logger import logger


def attach_lineage_metadata(
    df: pd.DataFrame,
    data_source: str,
    dag_run_id: str,
) -> pd.DataFrame:
    enriched = df.copy()
    enriched["data_source"] = data_source
    enriched["dag_run_id"] = dag_run_id
    return enriched


def sync_fact_lineage_and_horizon(
    db_config: DatabaseConfig,
    dag_run_id: Optional[str] = None,
) -> int:
    if dag_run_id is not None:
        update_fact_sql = """
            UPDATE fact_weather_forecasts AS f
            SET
                data_source = latest.data_source,
                dag_run_id = latest.dag_run_id,
                forecast_horizon_hours = ROUND(
                    (EXTRACT(EPOCH FROM (latest.forecast_time::timestamptz - latest.loaded_at)) / 3600.0)::numeric,
                    2
                )
            FROM (
                SELECT DISTINCT ON (dc.city_id, dt.time_id)
                    dc.city_id,
                    dt.time_id,
                    w.forecast_time,
                    w.loaded_at,
                    w.data_source,
                    w.dag_run_id
                FROM weather AS w
                JOIN dim_cities AS dc ON dc.city_name = w.cities
                JOIN dim_time AS dt ON dt.forecast_time = w.forecast_time
                WHERE w.dag_run_id = %s
                ORDER BY dc.city_id, dt.time_id, w.loaded_at DESC, w.id DESC
            ) AS latest
            WHERE f.city_id = latest.city_id
              AND f.time_id = latest.time_id;
        """
        params = (dag_run_id,)
    else:
        update_fact_sql = """
            UPDATE fact_weather_forecasts AS f
            SET
                data_source = latest.data_source,
                dag_run_id = latest.dag_run_id,
                forecast_horizon_hours = ROUND(
                    (EXTRACT(EPOCH FROM (latest.forecast_time::timestamptz - latest.loaded_at)) / 3600.0)::numeric,
                    2
                )
            FROM (
                SELECT DISTINCT ON (dc.city_id, dt.time_id)
                    dc.city_id,
                    dt.time_id,
                    w.forecast_time,
                    w.loaded_at,
                    w.data_source,
                    w.dag_run_id
                FROM weather AS w
                JOIN dim_cities AS dc ON dc.city_name = w.cities
                JOIN dim_time AS dt ON dt.forecast_time = w.forecast_time
                ORDER BY dc.city_id, dt.time_id, w.loaded_at DESC, w.id DESC
            ) AS latest
            WHERE f.city_id = latest.city_id
              AND f.time_id = latest.time_id
              AND (
                  f.dag_run_id IS DISTINCT FROM latest.dag_run_id
                  OR f.forecast_horizon_hours IS NULL
              );
        """
        params = ()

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
                cursor.execute(update_fact_sql, params)
                updated_rows = cursor.rowcount
        logger.info(
            f"Updated lineage and forecast horizon on {updated_rows} fact rows."
        )
        return updated_rows
    except psycopg2.Error as exc:
        logger.error(f"Database error updating fact lineage: {exc}")
        raise
    finally:
        if conn is not None:
            conn.close()


def archive_staging_to_parquet(
    db_config: DatabaseConfig,
    archive_dir: Path,
    retention_days: Optional[int] = None,
) -> Dict[str, int]:
    archive_dir.mkdir(parents=True, exist_ok=True)
    exported_by_month: Dict[str, int] = {}

    partition_copy_sql = """
        INSERT INTO weather_archive_partitioned (
            id, cities, latitude, longitude, forecast_time, temperature, feels_like,
            min_temp, max_temp, pressure, humidity, wind_speed, sea_level, ground_level,
            island_group, region, heat_index_delta, diurnal_temp_spread, heat_risk_category,
            dew_point_c, pressure_diff_hpa, est_elevation_m, wind_speed_kph, wind_category,
            data_source, dag_run_id, loaded_at
        )
        SELECT
            id, cities, latitude, longitude, forecast_time, temperature, feels_like,
            min_temp, max_temp, pressure, humidity, wind_speed, sea_level, ground_level,
            island_group, region, heat_index_delta, diurnal_temp_spread, heat_risk_category,
            dew_point_c, pressure_diff_hpa, est_elevation_m, wind_speed_kph, wind_category,
            data_source, dag_run_id, loaded_at
        FROM weather
        ON CONFLICT (id, loaded_at) DO NOTHING;
    """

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
                cursor.execute(partition_copy_sql)

            df = pd.read_sql_query("SELECT * FROM weather ORDER BY id ASC;", conn)
            if df.empty:
                return exported_by_month

            df["loaded_at_utc"] = pd.to_datetime(df["loaded_at"], utc=True)
            df["year_month"] = df["loaded_at_utc"].dt.strftime("%Y-%m")

            for year_month, group in df.groupby("year_month"):
                out_path = archive_dir / f"weather_{year_month}.parquet"
                export_df = group.drop(columns=["loaded_at_utc", "year_month"])
                export_df.to_parquet(out_path, index=False, compression="snappy")
                exported_by_month[str(year_month)] = len(export_df)

            if retention_days is not None and retention_days > 0:
                cutoff = datetime.now(timezone.utc) - timedelta(days=retention_days)
                with conn.cursor() as cursor:
                    cursor.execute("DELETE FROM weather WHERE loaded_at < %s;", (cutoff,))
                    deleted_rows = cursor.rowcount
                logger.info(
                    f"Pruned {deleted_rows} staging rows older than {retention_days} days."
                )

        return exported_by_month
    except Exception as exc:
        logger.error(f"Failed archiving staging table to Parquet: {exc}")
        raise
    finally:
        if conn is not None:
            conn.close()