from datetime import datetime, timedelta
import os
from airflow import DAG
from airflow.operators.python import PythonOperator

SCHEDULE = os.environ.get("SCHEDULE_CRON", "@hourly")

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="stock_pipeline",
    default_args=default_args,
    description="Fetch stock data and upsert into Postgres",
    schedule=SCHEDULE,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["stocks","alpha_vantage","postgres"],
):
    def run_fetcher(**context):
        from scripts.fetch_and_upsert import run
        return run()

    PythonOperator(
        task_id="fetch_and_upsert",
        python_callable=run_fetcher,
        provide_context=True,
    )
