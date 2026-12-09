from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    'owner': 'data_engineering_team',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=2),
}

PIPELINE = '/opt/airflow/nasa-fire-pipeline/producer'

with DAG(
    dag_id='nasa_fire_kafka_ingestion',
    default_args=default_args,
    description='NASA FIRMS fire detections to Kafka',
    schedule='@hourly',
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=['nasa', 'kafka', 'producer'],
) as dag:

    create_topic = BashOperator(
        task_id='create_topic',
        bash_command=f'python3 {PIPELINE}/create_topics.py',
    )

    run_producer = BashOperator(
        task_id='run_nasa_fire_producer',
        bash_command=f'python3 {PIPELINE}/producer.py',
    )

    create_topic >> run_producer
