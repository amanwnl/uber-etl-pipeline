# Uber Fares: End-to-End ETL Pipeline

An end-to-end ETL pipeline built on the Kaggle **Uber Fares Dataset**. Raw ride data is cleaned and enriched with
**PySpark**, loaded into a **PostgreSQL star schema**, validated with automated quality checks, and orchestrated with
**Apache Airflow**. SQL queries on top of the warehouse answer fare, demand and peak-hour questions.

## Architecture

```
Kaggle CSV --> PySpark (extract, clean, enrich) --> Parquet --> PostgreSQL star schema --> SQL analysis / BI tool
                         ^                                              ^
                         +------------- Airflow DAG (daily) ------------+
```

## Tech stack
Python, PySpark, Apache Airflow, PostgreSQL, SQL, pandas, SQLAlchemy

## Dataset
Kaggle: *Uber Fares Dataset* (search for it on kaggle.com/datasets). Download `uber.csv` and place it in `data/raw/`.
Expected columns: `Unnamed: 0, key, fare_amount, pickup_datetime, pickup_longitude, pickup_latitude,
dropoff_longitude, dropoff_latitude, passenger_count`.

## What the pipeline does
1. **Extract**: reads the CSV into Spark.
2. **Transform**: standardises names and types, removes duplicates, applies data quality rules
   (fare range, passenger count 1 to 6, coordinates inside the NYC bounding box, distance limits),
   and engineers features: haversine distance (km), fare per km, hour, day of week, weekend flag, date key.
   Rejected rows are saved separately in `data/processed/rides_rejected` for auditing.
3. **Load**: writes to `dim_date`, `dim_time` and `fact_rides` using staging tables and
   `INSERT ... ON CONFLICT DO NOTHING`, so re-runs and incremental loads never create duplicates.
4. **Validate**: post-load checks for empty tables, orphan keys, duplicate keys and invalid fares.
5. **Analyse**: `sql/analysis_queries.sql` uses joins, CTEs and window functions.

## Run it

```bash
python -m venv .venv && source .venv/bin/activate     # Windows: .venv\Scripts\activate
pip install -r requirements.txt
cp .env.example .env                                 # then edit the values and export them
createdb uber_dw                                      # or create the database in pgAdmin
python run_pipeline.py                                # runs the full pipeline without Airflow
```

Spark needs Java 8, 11 or 17 installed.

**With Airflow:** install Airflow (official constraints file), copy `dags/uber_fares_etl_dag.py` into your
`dags/` folder, set `UBER_ETL_HOME` to this project's path, and trigger the `uber_fares_etl` DAG.

## Project structure
```
etl/        extract.py, transform.py, load.py, validate.py, config.py
dags/       uber_fares_etl_dag.py
sql/        schema.sql, analysis_queries.sql
run_pipeline.py
```

## Results
Add after your first run: rows processed, rows rejected, and 2 to 3 insights from `analysis_queries.sql`
(for example peak hours, weekday vs weekend fares), plus screenshots of the Airflow DAG and any dashboard.

## Possible extensions
Power BI dashboard on the PostgreSQL warehouse, borough/zone dimension from coordinates, Docker Compose setup.
