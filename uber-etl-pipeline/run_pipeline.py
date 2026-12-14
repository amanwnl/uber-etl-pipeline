"""Run the whole pipeline locally without Airflow:  python run_pipeline.py"""
import logging
from etl.extract import get_spark, extract
from etl.transform import transform
from etl.load import load
from etl.validate import validate

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

if __name__ == "__main__":
    spark = get_spark()
    try:
        transform(extract(spark))
    finally:
        spark.stop()
    load()
    validate()
    logging.info("Pipeline finished successfully")
