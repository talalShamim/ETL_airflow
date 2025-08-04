from airflow import DAG # type: ignore
from airflow.operators.python import PythonOperator # type: ignore
from dags.extract_raw import main as extract_main
from dags.transform_staging import main as transform_main
from dags.load_presentation import main as load_main
from datetime import datetime, timedelta

default_args = {
    'owner': 'airflow',
    'retries': 2,
    'retry_delay': timedelta(minutes=2),
    'start_date': datetime(2025, 7, 28),
    
}

with DAG(
    dag_id='health_etl_dag',
    default_args=default_args,
    schedule='@daily',
    catchup=False,
    tags=['etl'],
) as dag:

    extract_task = PythonOperator(
    task_id='extract_raw',
    python_callable=extract_main,
)

    transform_task = PythonOperator(
    task_id='transform_staging',
    python_callable=transform_main,
)

    load_task = PythonOperator(
    task_id='load_presentation',
    python_callable=load_main,
)

    extract_task >> transform_task >> load_task
