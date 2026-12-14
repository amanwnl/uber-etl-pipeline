"""Extract: read the raw Kaggle CSV into a Spark DataFrame."""
import logging
from pyspark.sql import DataFrame, SparkSession
from etl.config import RAW_PATH

log = logging.getLogger(__name__)


def get_spark(app_name: str = "uber_fares_etl") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def extract(spark: SparkSession) -> DataFrame:
    if not RAW_PATH.exists():
        raise FileNotFoundError(
            f"{RAW_PATH} not found. Download the Kaggle 'Uber Fares Dataset' "
            "and place uber.csv in data/raw/ (see README)."
        )
    df = spark.read.csv(str(RAW_PATH), header=True, inferSchema=True)
    log.info("Extracted %s rows from %s", df.count(), RAW_PATH)
    return df
