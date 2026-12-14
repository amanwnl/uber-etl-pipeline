-- Star schema for Uber fares. Safe to re-run (IF NOT EXISTS everywhere).

CREATE TABLE IF NOT EXISTS dim_date (
    date_key     INT PRIMARY KEY,          -- yyyymmdd
    full_date    DATE NOT NULL,
    year         SMALLINT NOT NULL,
    month        SMALLINT NOT NULL,
    day          SMALLINT NOT NULL,
    day_of_week  SMALLINT NOT NULL,        -- 1 = Sunday ... 7 = Saturday
    is_weekend   BOOLEAN NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_time (
    hour         SMALLINT PRIMARY KEY,
    time_bucket  TEXT NOT NULL,
    is_peak      BOOLEAN NOT NULL
);

INSERT INTO dim_time (hour, time_bucket, is_peak)
SELECT h,
       CASE WHEN h BETWEEN 5 AND 11  THEN 'Morning'
            WHEN h BETWEEN 12 AND 16 THEN 'Afternoon'
            WHEN h BETWEEN 17 AND 21 THEN 'Evening'
            ELSE 'Night' END,
       (h BETWEEN 7 AND 9) OR (h BETWEEN 16 AND 19)
FROM generate_series(0, 23) AS h
ON CONFLICT (hour) DO NOTHING;

CREATE TABLE IF NOT EXISTS fact_rides (
    ride_id          BIGSERIAL PRIMARY KEY,
    ride_key         TEXT UNIQUE NOT NULL,   -- natural key from source, makes loads idempotent
    date_key         INT NOT NULL REFERENCES dim_date (date_key),
    hour             SMALLINT NOT NULL REFERENCES dim_time (hour),
    passenger_count  SMALLINT NOT NULL,
    fare_amount      NUMERIC(8, 2) NOT NULL,
    distance_km      NUMERIC(8, 3) NOT NULL,
    fare_per_km      NUMERIC(12, 3),
    pickup_ts        TIMESTAMP NOT NULL,
    pickup_latitude  DOUBLE PRECISION,
    pickup_longitude DOUBLE PRECISION,
    dropoff_latitude DOUBLE PRECISION,
    dropoff_longitude DOUBLE PRECISION
);

CREATE INDEX IF NOT EXISTS idx_fact_rides_date ON fact_rides (date_key);
CREATE INDEX IF NOT EXISTS idx_fact_rides_hour ON fact_rides (hour);
