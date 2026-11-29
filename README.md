# Weather Batch ETL Pipeline

An hourly batch ETL pipeline architecture, that pulls 5-day / 3-hour weather forecasts for 14 Philippine cities from the OpenWeatherMap API, validates the raw data, engineers meteorological and geospatial features with Pandas, and loads the results into PostgreSQL.
The whole ETL pipeline tasks (extract, transform, load) is orchestrated through Airflow .

## Table of Contents

- [Highlights](#highlights)
- [Architecture](#architecture)
- [Tech Stack](#tech-stack)
- [Project Structure](#project-structure)
- [Data Coverage](#data-coverage)
- [Getting Started](#getting-started)

## Highlights

- **Fully orchestrated:** a four-task Airflow DAG (`extract → validate → transform → load`) on an `@hourly` schedule.
- **Quality gate:** raw data is checked for nulls, schema conformity, and duplicate city and timestamp pairs before it is transformed.
- **Composable transforms:** feature engineering is built from small Pandas functions chained with `.pipe()`.
- **Efficient loading:** records are written to PostgreSQL in batches with `psycopg2.extras.execute_values`.
- **Reproducible environment:** Airflow and both PostgreSQL instances run in Docker Compose.

## Architecture

Each run follows the same path: the API response is flattened into a raw CSV snapshot, validated, transformed into a clean CSV, and then batch-inserted into PostgreSQL.

![Weather batch ETL pipeline architecture](docs/architecture.svg)

### DAG Tasks

DAG ID: `weather_etl_pipeline`

| # | Task | Module | What it does |
|---|------|--------|--------------|
| 1 | `extract_weather_data` | `src/extract.py` | Calls the 5-day / 3-hour forecast endpoint for each city and writes `data/raw/raw_weather.csv`. |
| 2 | `validate_raw_data` | `src/quality.py` | Checks for nulls, expected schema, and unique city and timestamp pairs. Fails the run on violations. |
| 3 | `transform_weather_data` | `src/transform.py` | Standardizes the schema and engineers features with chained `.pipe()` steps. Writes `data/processed/clean_data.csv`. |
| 4 | `load_to_postgres` | `src/load.py` | Creates the table from `sql/weather.sql` if needed and batch-inserts the clean records. |

## Tech Stack

| Layer | Technology |
|-------|------------|
| Language | Python 3.14 |
| Orchestration | Apache Airflow (`LocalExecutor`) |
| Processing | Pandas, NumPy |
| Database | PostgreSQL 16 via `psycopg2` |
| Containerization | Docker and Docker Compose |

## Project Structure

```text
orchestration/
├── dags/
│   └── weather_etl_dag.py      # Hourly Airflow DAG definition
├── data/
│   ├── raw/                    # Raw CSV snapshots (raw_weather.csv)
│   └── processed/              # Transformed datasets (clean_data.csv)
├── logs/                       # Airflow task logs
├── sql/
│   └── weather.sql             # PostgreSQL DDL
├── src/
│   ├── utils/
│   │   └── logger.py           # Centralized logger
│   ├── extract.py              # OpenWeatherMap forecast extractor
│   ├── quality.py              # Data validation and quality checks
│   ├── transform.py            # Schema standardization and feature engineering
│   └── load.py                 # CSV persistence and PostgreSQL batch loader
├── tests/                      # Unit tests
├── .env.example                # Environment variable template
├── docker-compose.yml          # Airflow and PostgreSQL services
├── Dockerfile                  # Custom Airflow image with dependencies
└── requirements.txt            # Python dependencies
```

## Data Coverage

Each hourly run extracts **40 three-hour forecast intervals** for **14 Philippine cities**, giving 14 × 40 = **560 records per run**.

| Stage | File | Shape |
|-------|------|-------|
| Raw | `data/raw/raw_weather.csv` | 560 rows × 13 columns |
| Processed | `data/processed/clean_data.csv` | 560 rows × 23 columns |

<!-- TODO: your original README was cut off here. Add the full city list grouped by region
     (Luzon, Visayas, Mindanao) and the list of engineered features
     (the 10 columns added between raw and processed). -->

**Cities:** _list the 14 cities by island group (Luzon, Visayas, Mindanao)._

**Engineered features:** _list the 10 meteorological and geospatial columns added by `transform.py`._

## Getting Started

### Prerequisites

- Docker and Docker Compose
- An [OpenWeatherMap API key](https://openweathermap.org/api)

### Setup

```bash
# 1. Configure environment variables
cp .env.example .env
# Edit .env and add your OpenWeatherMap API key and database credentials

# 2. Build and start all services
docker compose up -d --build
```

### Run the pipeline

Open the Airflow web UI, enable the weather DAG, and trigger a run, or wait for the next hourly schedule.
