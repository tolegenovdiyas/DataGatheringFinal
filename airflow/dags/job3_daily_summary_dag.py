from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import sys

sys.path.append("/opt/airflow/src")

from job3_analytics import run
run()
with DAG(
    dag_id="job3_daily_summary",
    start_date=datetime(2024, 1, 1),
    schedule_interval="@daily",
    catchup=False,
) as dag:

    PythonOperator(
        task_id="daily_analytics",
        python_callable=run
    )
