from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime

with DAG('test_dag', start_date=datetime(2024,1,1), schedule_interval=None) as dag:
    PythonOperator(task_id='test', python_callable=lambda: print("OK"))
