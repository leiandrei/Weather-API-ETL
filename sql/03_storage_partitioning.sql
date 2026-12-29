ALTER TABLE weather
    ADD COLUMN IF NOT EXISTS data_source VARCHAR(32) NOT NULL DEFAULT 'live_api',
    ADD COLUMN IF NOT EXISTS dag_run_id VARCHAR(128) NOT NULL DEFAULT 'legacy_run';

ALTER TABLE fact_weather_forecasts
    ADD COLUMN IF NOT EXISTS data_source VARCHAR(32) NOT NULL DEFAULT 'live_api',
    ADD COLUMN IF NOT EXISTS dag_run_id VARCHAR(128) NOT NULL DEFAULT 'legacy_run',
    ADD COLUMN IF NOT EXISTS forecast_horizon_hours NUMERIC(6, 2);

CREATE INDEX IF NOT EXISTS idx_weather_city_forecast_time
    ON weather (cities, forecast_time DESC);

CREATE INDEX IF NOT EXISTS idx_weather_loaded_at_brin
    ON weather USING BRIN (loaded_at);

CREATE INDEX IF NOT EXISTS idx_weather_dag_run_id
    ON weather (dag_run_id);

CREATE INDEX IF NOT EXISTS idx_fact_forecasts_time_city
    ON fact_weather_forecasts (time_id, city_id);

CREATE TABLE IF NOT EXISTS weather_archive_partitioned (
    id BIGINT NOT NULL,
    cities VARCHAR(100) NOT NULL,
    latitude NUMERIC(9, 4) NOT NULL,
    longitude NUMERIC(9, 4) NOT NULL,
    forecast_time TIMESTAMP NOT NULL,
    temperature NUMERIC(6, 2) NOT NULL,
    feels_like NUMERIC(6, 2) NOT NULL,
    min_temp NUMERIC(6, 2) NOT NULL,
    max_temp NUMERIC(6, 2) NOT NULL,
    pressure INT NOT NULL,
    humidity INT NOT NULL,
    wind_speed NUMERIC(6, 2) NOT NULL,
    sea_level INT NOT NULL,
    ground_level INT NOT NULL,
    island_group VARCHAR(50) NOT NULL,
    region VARCHAR(100) NOT NULL,
    heat_index_delta NUMERIC(6, 2) NOT NULL,
    diurnal_temp_spread NUMERIC(6, 2) NOT NULL,
    heat_risk_category VARCHAR(50) NOT NULL,
    dew_point_c NUMERIC(6, 2) NOT NULL,
    pressure_diff_hpa INT NOT NULL,
    est_elevation_m NUMERIC(8, 2) NOT NULL,
    wind_speed_kph NUMERIC(6, 2) NOT NULL,
    wind_category VARCHAR(50) NOT NULL,
    data_source VARCHAR(32) NOT NULL DEFAULT 'live_api',
    dag_run_id VARCHAR(128) NOT NULL DEFAULT 'legacy_run',
    loaded_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (id, loaded_at)
) PARTITION BY RANGE (loaded_at);

CREATE TABLE IF NOT EXISTS weather_archive_2026_11
    PARTITION OF weather_archive_partitioned
    FOR VALUES FROM ('2026-11-01 00:00:00+00') TO ('2026-12-01 00:00:00+00');

CREATE TABLE IF NOT EXISTS weather_archive_2026_12
    PARTITION OF weather_archive_partitioned
    FOR VALUES FROM ('2026-12-01 00:00:00+00') TO ('2027-01-01 00:00:00+00');

CREATE TABLE IF NOT EXISTS weather_archive_2027_01
    PARTITION OF weather_archive_partitioned
    FOR VALUES FROM ('2027-01-01 00:00:00+00') TO ('2027-02-01 00:00:00+00');

CREATE TABLE IF NOT EXISTS weather_archive_2027_02
    PARTITION OF weather_archive_partitioned
    FOR VALUES FROM ('2027-02-01 00:00:00+00') TO ('2027-03-01 00:00:00+00');

CREATE TABLE IF NOT EXISTS weather_archive_default
    PARTITION OF weather_archive_partitioned DEFAULT;