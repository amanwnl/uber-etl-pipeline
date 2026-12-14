"""Post-load data quality checks. Raises if any check fails."""
import logging
from sqlalchemy import create_engine, text
from etl import config as C

log = logging.getLogger(__name__)

CHECKS = {
    "fact table is not empty":
        "SELECT COUNT(*) = 0 FROM fact_rides",
    "no orphan date keys":
        "SELECT COUNT(*) > 0 FROM fact_rides f LEFT JOIN dim_date d USING (date_key) WHERE d.date_key IS NULL",
    "no orphan hours":
        "SELECT COUNT(*) > 0 FROM fact_rides f LEFT JOIN dim_time t USING (hour) WHERE t.hour IS NULL",
    "no duplicate ride keys":
        "SELECT COUNT(*) > 0 FROM (SELECT ride_key FROM fact_rides GROUP BY ride_key HAVING COUNT(*) > 1) x",
    "no null or non-positive fares":
        "SELECT COUNT(*) > 0 FROM fact_rides WHERE fare_amount IS NULL OR fare_amount <= 0",
}  # each query returns TRUE when the check FAILS


def validate() -> None:
    engine = create_engine(C.PG_URL)
    failed = []
    with engine.connect() as conn:
        for name, sql in CHECKS.items():
            bad = conn.execute(text(sql)).scalar()
            log.info("%s: %s", name, "FAILED" if bad else "ok")
            if bad:
                failed.append(name)
    if failed:
        raise AssertionError(f"Data quality checks failed: {failed}")
