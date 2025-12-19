from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import sys

sys.path.append("/opt/airflow/src")

from job2_cleaner import run
run()

with DAG(
    dag_id="job2_clean_store",
    start_date=datetime(2024, 1, 1),
    schedule_interval="@hourly",
    catchup=False,
) as dag:

    PythonOperator(
        task_id="clean_and_store",
        python_callable=run
    )
