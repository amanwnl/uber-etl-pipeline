"""Central configuration. Values come from environment variables (see .env.example)."""
import os
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
RAW_PATH = Path(os.getenv("UBER_RAW_PATH", BASE_DIR / "data" / "raw" / "uber.csv"))
PROCESSED_DIR = BASE_DIR / "data" / "processed" / "rides_clean"
REJECTED_DIR = BASE_DIR / "data" / "processed" / "rides_rejected"
SCHEMA_SQL = BASE_DIR / "sql" / "schema.sql"

PG = {
    "host": os.getenv("PG_HOST", "localhost"),
    "port": os.getenv("PG_PORT", "5432"),
    "dbname": os.getenv("PG_DB", "uber_dw"),
    "user": os.getenv("PG_USER", "postgres"),
    "password": os.getenv("PG_PASSWORD", "postgres"),
}
PG_URL = "postgresql+psycopg2://{user}:{password}@{host}:{port}/{dbname}".format(**PG)

# Business rules used for cleaning (New York City bounding box and fare limits)
MIN_FARE, MAX_FARE = 2.5, 500.0
MIN_PASSENGERS, MAX_PASSENGERS = 1, 6
LAT_RANGE = (40.4, 41.0)
LON_RANGE = (-74.3, -73.6)
MAX_DISTANCE_KM = 100.0
