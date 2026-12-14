"""Airflow DAG: extract/transform (PySpark) -> load (PostgreSQL) -> validate.

Copy or symlink this file into your Airflow dags folder and set PROJECT_DIR
(or keep the project at the default path below).
"""
import os
import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

PROJECT_DIR = os.getenv("UBER_ETL_HOME", os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
sys.path.insert(0, PROJECT_DIR)

default_args = {
    "owner": "aman",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def _transform():
    from etl.extract import get_spark, extract
    from etl.transform import transform
    spark = get_spark()
    try:
        transform(extract(spark))
    finally:
        spark.stop()


def _load():
    from etl.load import load
    load()


def _validate():
    from etl.validate import validate
    validate()


with DAG(
    dag_id="uber_fares_etl",
    description="End-to-end ETL for the Kaggle Uber fares dataset",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["etl", "uber", "spark", "postgres"],
) as dag:
    transform_task = PythonOperator(task_id="extract_and_transform", python_callable=_transform)
    load_task = PythonOperator(task_id="load_to_postgres", python_callable=_load)
    validate_task = PythonOperator(task_id="data_quality_checks", python_callable=_validate)

    transform_task >> load_task >> validate_task
