from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG('test_connection', start_date=datetime(2026, 1, 1), schedule_interval=None, catchup=False) as dag:
    task = BashOperator(task_id='print_date', bash_command='date')