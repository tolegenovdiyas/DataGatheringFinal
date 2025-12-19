from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import sys

sys.path.append("/opt/airflow/src")

from job1_producer import run
run()
with DAG(
    dag_id="job1_ingestion",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
) as dag:

    PythonOperator(
        task_id="produce_exchange_rates",
        python_callable=run
    )
