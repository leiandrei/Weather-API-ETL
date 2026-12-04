CREATE TABLE IF NOT EXISTS dim_cities (
    city_id SERIAL PRIMARY KEY,
    city_name VARCHAR(100) UNIQUE NOT NULL,
    latitude DOUBLE PRECISION NOT NULL,
    longitude DOUBLE PRECISION NOT NULL,
    island_group VARCHAR(50) NOT NULL,
    region VARCHAR(100) NOT NULL,
    est_elevation_m DOUBLE PRECISION NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_time (
    time_id SERIAL PRIMARY KEY,
    forecast_time TIMESTAMP UNIQUE NOT NULL,
    forecast_date DATE NOT NULL,
    forecast_hour INTEGER NOT NULL,
    day_of_week INTEGER NOT NULL,
    day_name VARCHAR(15) NOT NULL,
    time_of_day_bucket VARCHAR(20) NOT NULL,
    is_weekend BOOLEAN NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_weather_classification (
    risk_profile_id SERIAL PRIMARY KEY,
    heat_risk_category VARCHAR(50) NOT NULL,
    wind_category VARCHAR(50) NOT NULL,
    UNIQUE (heat_risk_category, wind_category)
);


CREATE TABLE IF NOT EXISTS fact_weather_forecasts (
    forecast_id BIGSERIAL PRIMARY KEY,
    city_id INTEGER NOT NULL REFERENCES dim_cities(city_id),
    time_id INTEGER NOT NULL REFERENCES dim_time(time_id),
    risk_profile_id INTEGER NOT NULL REFERENCES dim_weather_classification(risk_profile_id),
    temperature DOUBLE PRECISION NOT NULL,
    feels_like DOUBLE PRECISION NOT NULL,
    min_temp DOUBLE PRECISION NOT NULL,
    max_temp DOUBLE PRECISION NOT NULL,
    heat_index_delta DOUBLE PRECISION NOT NULL,
    diurnal_temp_spread DOUBLE PRECISION NOT NULL,
    dew_point_c DOUBLE PRECISION NOT NULL,
    pressure INTEGER NOT NULL,
    humidity INTEGER NOT NULL,
    sea_level INTEGER NOT NULL,
    ground_level INTEGER NOT NULL,
    pressure_diff_hpa INTEGER NOT NULL,
    wind_speed DOUBLE PRECISION NOT NULL,
    wind_speed_kph DOUBLE PRECISION NOT NULL,
    loaded_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (city_id, time_id)
);

CREATE INDEX IF NOT EXISTS idx_fact_weather_city_id ON fact_weather_forecasts(city_id);
CREATE INDEX IF NOT EXISTS idx_fact_weather_time_id ON fact_weather_forecasts(time_id);
CREATE INDEX IF NOT EXISTS idx_fact_weather_risk_id ON fact_weather_forecasts(risk_profile_id);