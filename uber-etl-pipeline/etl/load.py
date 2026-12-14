"""Load: push cleaned data into a PostgreSQL star schema (idempotent / incremental)."""
import logging
import pandas as pd
from sqlalchemy import create_engine, text
from etl import config as C

log = logging.getLogger(__name__)

FACT_COLS = [
    "ride_key", "date_key", "hour", "passenger_count", "fare_amount", "distance_km",
    "fare_per_km", "pickup_ts", "pickup_latitude", "pickup_longitude",
    "dropoff_latitude", "dropoff_longitude",
]


def load() -> None:
    engine = create_engine(C.PG_URL)
    df = pd.read_parquet(C.PROCESSED_DIR)

    dim_date = (
        df[["date_key", "year", "month", "day", "day_of_week", "is_weekend"]]
        .drop_duplicates("date_key")
        .assign(full_date=lambda d: pd.to_datetime(
            dict(year=d.year, month=d.month, day=d.day)))
    )
    fact = df[FACT_COLS]

    with engine.begin() as conn:
        conn.exec_driver_sql(C.SCHEMA_SQL.read_text())  # creates tables if missing
        dim_date.to_sql("stg_dim_date", conn, if_exists="replace", index=False)
        fact.to_sql("stg_fact_rides", conn, if_exists="replace", index=False,
                    chunksize=50_000, method="multi")
        conn.execute(text("""
            INSERT INTO dim_date (date_key, full_date, year, month, day, day_of_week, is_weekend)
            SELECT date_key, full_date::date, year, month, day, day_of_week, is_weekend
            FROM stg_dim_date
            ON CONFLICT (date_key) DO NOTHING;
        """))
        result = conn.execute(text(f"""
            INSERT INTO fact_rides ({", ".join(FACT_COLS)})
            SELECT {", ".join(FACT_COLS)} FROM stg_fact_rides
            ON CONFLICT (ride_key) DO NOTHING;
        """))
        log.info("Inserted %s new rides (existing rides skipped)", result.rowcount)
        conn.execute(text("DROP TABLE IF EXISTS stg_dim_date, stg_fact_rides;"))
