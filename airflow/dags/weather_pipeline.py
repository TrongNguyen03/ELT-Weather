from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import subprocess
import sys
sys.path.insert(0, "/opt/airflow/ingestion")

from weather_ingest import ingest_weather
from air_ingest import ingest_air_quality
from consumer_minio import consume_batch as consume_minio_batch
from consumer_postgres import consume_batch as consume_postgres_batch

default_args = {
    "owner": "data-engineer",
    "depends_on_past": False,
    "retries": 3,
    "retry_delay": timedelta(seconds=20)
}

with DAG(
    dag_id="weather_pipeline",
    default_args=default_args,
    schedule_interval="5 * * * *",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["weather", "air_quality", "elt"]
) as dag:

    ingest_task = PythonOperator(
        task_id="ingest_weather",
        python_callable=ingest_weather
    )

    ingest_air_quality_task = PythonOperator(
        task_id="ingest_air_quality",
        python_callable=ingest_air_quality
    )

    consumer_minio_task = PythonOperator(
        task_id="consume_to_minio",
        python_callable=consume_minio_batch,
        op_kwargs={"max_messages": 50, "timeout_sec": 30}
    )

    consumer_postgres_task = PythonOperator(
        task_id="consume_to_postgres",
        python_callable=consume_postgres_batch,
        op_kwargs={"max_messages": 50, "timeout_sec": 30}
    )

    def dbt_run():
        subprocess.run("""
            set -e
            mkdir -p /tmp/dbt_logs /tmp/dbt_target
            export DBT_LOG_PATH=/tmp/dbt_logs
            export DBT_TARGET_PATH=/tmp/dbt_target
            cd /opt/airflow/dbt
            dbt run --profile weather_profile --target dev
        """, shell=True, check=True)

    dbt_task = PythonOperator(
        task_id="dbt_transform",
        python_callable=dbt_run
    )

    [ingest_task, ingest_air_quality_task] >> consumer_minio_task
    [ingest_task, ingest_air_quality_task] >> consumer_postgres_task
    consumer_postgres_task >> dbt_task
