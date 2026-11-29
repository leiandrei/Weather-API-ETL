## 5. Workflow

**Legend:** `[ ]` to do · `[x]` done. Each phase ends with a **Done when** check.

### Phase 0: Setup & Decisions

- ✅ **T0.1** Install Docker (with Compose), Python 3.11+, Git, and `psql` or a GUI client (DBeaver/pgAdmin).
- ✅ **T0.2** Create the Git repository with the structure above, a `.gitignore` and a `.env.example`.
- ✅ **T0.3** Choose the Airflow version. Use the **current stable release** and read its docs for the authoring API, since import paths and features changed between major versions (Airflow 3 moved the DAG authoring API to `airflow.sdk` and renamed Datasets to Assets).
- [ ] **T0.4** Choose 5 cities and fields: temperature, humidity, wind speed, pressure, weather code, timestamp.
- [ ] **T0.5** Read the Open-Meteo docs: hourly forecast parameters, how to request a date range, and the historical (archive) API and its availability window.

**Done when:** `docker compose version` works and the repo is initialized.

---

### Phase 1: Dockerized Stack

- [ ] **T1.1** Write a `docker-compose.yml` with:
  - `warehouse-db`: PostgreSQL for your data, with a named volume, and `sql/init/` mounted into the init directory
  - `airflow-db`: a **separate** PostgreSQL for Airflow metadata
  - Airflow services from the official compose file for your version, simplified to **`LocalExecutor`**
- [ ] **T1.2** Write a `Dockerfile` that extends the Airflow image and installs `requirements.txt`. Add health checks and `depends_on` conditions so services start in order.
- [ ] **T1.3** Mount `dags/`, `include/`, `sql/`, `data/` and `logs/` into the Airflow containers, and add `include/` to the Python path.
- [ ] **T1.4** Define the warehouse connection **as an environment variable** (`AIRFLOW_CONN_WAREHOUSE_DB=...`) so it needs no clicking in the UI and stays out of Git.
- [ ] **T1.5** Write the init SQL: schemas `raw`, `staging`, `analytics` and `ops` (for run logs), plus a read-only user for analysis.
- [ ] **T1.6** Start the stack, open the Airflow UI, and connect to the warehouse with `psql`.
- [ ] **T1.7** Add a trivial "hello" DAG to confirm the scheduler picks up files from `dags/`.

**Done when:** `docker compose up` brings up everything, the UI loads, and the hello DAG runs.

---

### Phase 2: Pipeline Logic (plain Python, no Airflow yet)

Build the workload first so you can test it independently of the orchestrator.

- [ ] **T2.1** Design the warehouse model:
  - `raw.weather_observations` (as ingested: city, timestamp, values, `ingested_at`, `source_file`)
  - `staging.weather_observations` (cleaned and typed)
  - `analytics.dim_location` and `analytics.fact_weather_observation`
  - a **unique constraint** on (`location_id`, `observed_at`)
- [ ] **T2.2** Write `extract.py`: call the API for one city and a time window, with timeouts and error handling, and write a CSV to `data/raw/`. Make the function take its **time window as an argument**, since Airflow will pass it in.
- [ ] **T2.3** Write `transform.py` (pandas): cast types, standardize units, normalize city names, drop duplicates and null keys, derive fields. Output to `data/processed/`.
- [ ] **T2.4** Write `load.py`: load into `raw`/`staging`, upsert dimensions, then load facts with `INSERT ... ON CONFLICT`. It must be **idempotent**, so running the same window twice gives the same result.
- [ ] **T2.5** Write `quality.py`: checks for row counts, null keys and plausible value ranges, returning clear pass/fail results.
- [ ] **T2.6** Make output filenames **deterministic per city and window** (e.g. `weather_{city}_{start}_{end}.csv`) so reruns overwrite instead of piling up.
- [ ] **T2.7** Run the functions manually from a Python shell or script and check the results in Postgres.
- [ ] **T2.8** Add unit tests for `transform.py` and `quality.py` using saved sample API responses.

**Done when:** you can run extract → transform → load by hand for a time window, and a second run causes no duplicates.

---

### Phase 3: Your First DAG

- [ ] **T3.1** Create `weather_ingest.py` using the **TaskFlow API**: `extract → transform → load → quality_check`.
- [ ] **T3.2** Schedule it hourly (`schedule="@hourly"`), set `start_date`, `catchup=False` for now, and add `default_args` and tags.
- [ ] **T3.3** Pass the run's **data interval** (`data_interval_start`/`data_interval_end`) into the extract task instead of using "now". Look at how it differs from the logical date.
- [ ] **T3.4** Use Jinja templating at least once (e.g. in a templated file path or SQL).
- [ ] **T3.5** Read the cities list from an **Airflow Variable** (or DAG params) rather than hardcoding it.
- [ ] **T3.6** Pass only small values (a file path, a row count) between tasks through XCom. Write down why you shouldn't pass DataFrames.
- [ ] **T3.7** Trigger the DAG manually, then let it run on schedule. Explore the Graph, Grid and Logs views.

**Done when:** the DAG runs hourly without manual steps and loads fresh rows.

---

### Phase 4: Reliability

- [ ] **T4.1** Add `retries`, `retry_delay` and **exponential backoff** to the extract task. Add `execution_timeout` to each task.
- [ ] **T4.2** Set `max_active_runs=1` so overlapping runs can't conflict. Confirm what happens when a run takes longer than the interval.
- [ ] **T4.3** Write an `on_failure_callback` that logs a clear message and writes a row to `ops.pipeline_alerts` in the warehouse.
- [ ] **T4.4** Practice **trigger rules**: add a cleanup task that always runs (`all_done`) and a task that only runs on upstream failure (`one_failed`).
- [ ] **T4.5** Test idempotency through Airflow: **clear a successful run** and confirm the rerun creates no duplicate rows.
- [ ] **T4.6** Add `depends_on_past` on one task experimentally, observe the effect, and decide whether you want it.
- [ ] **T4.7** Make sure logs are useful: log the city, window, row counts and file names in each task.

**Done when:** you can break a task on purpose and watch retries, callbacks and cleanup behave as designed.

---

### Phase 5: Scaling the DAG

- [ ] **T5.1** Change extraction to **dynamic task mapping**: one mapped task per city using `.expand(...)`. Adding a city to the Variable should add a task with no code change.
- [ ] **T5.2** Group related tasks with **TaskGroups** (e.g. an `extract_transform` group).
- [ ] **T5.3** Create a **pool** (e.g. `weather_api`, 2 slots) and assign the mapped extract tasks to it to limit concurrent API calls.
- [ ] **T5.4** Add **branching**: if extraction returns no new data, skip transform and load. Mind the trigger rules on downstream tasks so they aren't skipped by mistake.
- [ ] **T5.5** Add a **sensor** that waits for the expected raw file(s) to appear before the transform runs. Try `mode="reschedule"` and note why it's better than occupying a worker slot.
- [ ] **T5.6** Gather the mapped results (lists of file paths) with a downstream task and pass them on through XCom.

**Done when:** the DAG fans out per city, respects the pool, and skips cleanly when there's nothing to do.

---

### Phase 6: Scheduling, Catchup & Backfills

- [ ] **T6.1** Make extract fetch exactly the run's data interval. Use the forecast API for recent windows and the archive API for older ones (check each API's availability window).
- [ ] **T6.2** Turn `catchup=True` on a test copy of the DAG and set `start_date` a few days back. Watch it create the missed runs and note the effect of `max_active_runs`.
- [ ] **T6.3** Run a **backfill** for a past date range, from the CLI (`airflow dags backfill ...` or the UI/API equivalent for your version).
- [ ] **T6.4** Confirm the backfilled data matches what scheduled runs would have produced, with no duplicates and no gaps.
- [ ] **T6.5** Practice **clearing and re-running** a single task, a task and its downstream tasks, and a whole run.
- [ ] **T6.6** Compare presets and cron expressions (`@daily`, `0 */6 * * *`) and test how `start_date` and the timezone affect the first run.
- [ ] **T6.7** Write a short note in the README: "How I would backfill safely."

**Done when:** you can reload a week of history through Airflow and explain why reruns are safe.

---

### Phase 7: Multi-DAG Orchestration

- [ ] **T7.1** Split the work. `weather_ingest` (hourly) ends by updating an **Asset** (Dataset in older versions) that represents the warehouse's staging table.
- [ ] **T7.2** Create `weather_marts.py`, **scheduled on that asset**, so it runs automatically when new data lands rather than on a clock.
- [ ] **T7.3** In `weather_marts`, build analytics tables with SQL operators: `analytics.daily_weather_summary` (daily min/max/avg), `analytics.latest_observation` (window function), and a hottest-city-per-day view (`RANK()`).
- [ ] **T7.4** Practice an **explicit** cross-DAG dependency too: a small DAG using `TriggerDagRunOperator`, or `ExternalTaskSensor` on another DAG. Compare it with asset scheduling and note when you'd use each.
- [ ] **T7.5** Create `weather_maintenance.py` (daily): delete raw and processed files older than N days, `VACUUM ANALYZE` the main tables, and trim old `ops` rows.
- [ ] **T7.6** Pass configuration to a manually triggered run using **DAG params**, e.g. a one-off run for a specific city and date range.

**Done when:** new ingested data automatically triggers the marts DAG, and the maintenance DAG runs on its own schedule.

---

### Phase 8: Data Quality & Observability

- [ ] **T8.1** Turn quality checks into a **gate**: if checks fail, downstream tasks (marts) don't run and an alert is recorded.
- [ ] **T8.2** Use SQL-based check operators (e.g. the common-SQL provider's check operators) for checks that belong in the database: row counts, null checks, value ranges, freshness.
- [ ] **T8.3** Add a **freshness check**: alert if the newest observation is older than expected.
- [ ] **T8.4** Write a run log: each run inserts into `ops.pipeline_runs` (DAG, run id, window, rows extracted/loaded, duration, status).
- [ ] **T8.5** Write SQL over `ops.pipeline_runs` and `ops.pipeline_alerts` to answer: "Which task fails most?", "How long do runs take over time?", "Were there gaps in the last 7 days?"
- [ ] **T8.6** Take a tour of the UI as an operator: Grid view, Gantt/duration views, task logs, task instance details, and the Assets view.

**Done when:** bad data stops the pipeline, and you can answer "is the pipeline healthy?" from SQL alone.

---

### Phase 9: Testing & Wrap-up

- [ ] **T9.1** Write a **DAG integrity test** with pytest that loads the DagBag and asserts: no import errors, every DAG has tags and an owner, retries are set, and no cycles.
- [ ] **T9.2** Run `airflow dags test <dag> <date>` and `airflow tasks test` on your DAGs.
- [ ] **T9.3** Complete the **failure drills** in Section 6 and record what happened.
- [ ] **T9.4** Rebuild from scratch: `docker compose down -v`, then `up`, and verify the whole stack comes up and the pipeline runs.
- [ ] **T9.5** Write `README.md`: architecture diagram, how to start and stop, how to run a backfill, DAG descriptions, and your design decisions.
- [ ] **T9.6** Write a short "lessons learned" section: what surprised you, and what you'd do differently.
- [ ] **T9.7** Tick off the checklist in Section 2.

**Done when:** a clean clone can be brought up with one command and passes the tests.

---

## 6. Failure Drills

Breaking things on purpose is the fastest way to learn orchestration. For each drill, predict what Airflow will do **before** you run it, then compare.

| # | Drill | What to observe |
|---|---|---|
| 1 | Point the API URL at a bad address | Retries, backoff timing, failure callback, final state |
| 2 | Make the API return malformed or empty data | Quality gate, branching, whether bad data reaches the warehouse |
| 3 | Stop `warehouse-db` mid-run | Load task retries, connection errors in logs, recovery after restart |
| 4 | Make one city's extract always fail | Mapped task behavior and what happens to downstream tasks |
| 5 | Add a `sleep` longer than `execution_timeout` | Timeout handling and task state |
| 6 | Trigger the same run twice | Idempotency and `max_active_runs` |
| 7 | Pause the DAG for a day, then unpause with `catchup` on and off | Missed intervals and the catchup surprise |
| 8 | Delete a raw file the sensor expects | Sensor timeout, reschedule mode, downstream skipping |
| 9 | Change the schedule after runs exist | Effect on existing runs and data intervals |
| 10 | Restart the Airflow containers mid-run | How running tasks recover |

---

## 7. Stretch Goals (still only Python, PostgreSQL, Docker, Airflow)

- [ ] **Custom hook and operator:** write an `OpenMeteoHook` and `OpenMeteoToCsvOperator` instead of a plain task, and compare the two designs.
- [ ] **Custom sensor** that waits for fresh API data.
- [ ] **DAG factory:** generate one DAG per city (or per data source) from a config file.
- [ ] **DockerOperator:** run extract inside its own container instead of the Airflow worker, and see what the isolation costs and buys.
- [ ] **Deferrable operators or sensors** using the triggerer, to free worker slots while waiting.
- [ ] **Airflow settings:** try different parallelism and concurrency limits, and see how `LocalExecutor` behaves under load.
- [ ] **Incremental/CDC-style loading:** track a high-water mark per city in `ops` and extract only what's new.
- [ ] **SCD Type 2** on `dim_location` using SQL tasks.
- [ ] **Secrets handling:** compare environment-variable connections with the Airflow secrets backend options and note the trade-offs.
- [ ] **Performance:** compare `COPY` vs `INSERT` loading, and add indexes based on the analytics queries.

---

## 8. Definition of Done

- [ ] The full stack starts with one `docker compose up` and needs no cloud services or paid tools.
- [ ] `weather_ingest` runs on schedule, fans out per city, and loads the warehouse idempotently.
- [ ] `weather_marts` runs automatically from asset updates, and `weather_maintenance` runs daily.
- [ ] Backfills work and reruns never create duplicates.
- [ ] A failed quality check stops downstream tasks and records an alert.
- [ ] DAG integrity tests and unit tests pass.
- [ ] All 10 failure drills are completed with notes.
- [ ] The concepts checklist in Section 2 is fully ticked.
- [ ] No secrets are committed to Git, and the README explains how to run everything.