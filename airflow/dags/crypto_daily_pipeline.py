"""DAG Bloc 4 : disponibilité DB -> Spark -> qualité des statistiques."""

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook


def check_postgresql():
    PostgresHook("postgres_default").get_first("SELECT 1")


def check_daily_stats(**context):
    stat_date = context["data_interval_start"].date()
    row = PostgresHook("postgres_default").get_first(
        "SELECT COUNT(*), MIN(observation_count) FROM daily_crypto_stats WHERE date = %s",
        parameters=(stat_date,),
    )
    if not row or row[0] == 0 or row[1] < 1:
        raise AirflowFailException(f"Statistiques absentes ou invalides pour {stat_date}")


with DAG(
    dag_id="crypto_daily_spark_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule="15 1 * * *",
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data-platform", "retries": 3, "retry_delay": timedelta(minutes=2)},
    tags=["crypto", "spark", "data-quality"],
) as dag:
    check_db = PythonOperator(task_id="check_postgresql", python_callable=check_postgresql)
    run_spark = SparkSubmitOperator(
        task_id="compute_daily_statistics",
        conn_id="spark_default",
        application="/opt/spark/jobs/daily_crypto_stats.py",
        application_args=["--date", "{{ data_interval_start | ds }}"],
        packages="org.postgresql:postgresql:42.7.4",
        env_vars={
            "PG_HOST": "postgres", "PG_PORT": "5432",
            "PG_DB": os.getenv("POSTGRES_DB", "cryptowatch_db"),
            "PG_USER": os.getenv("POSTGRES_USER", "airflow"),
            "PG_PASSWORD": os.environ.get("POSTGRES_PASSWORD", "airflow"),
        },
        verbose=True,
    )
    quality = PythonOperator(task_id="data_quality_check", python_callable=check_daily_stats)
    check_db >> run_spark >> quality
