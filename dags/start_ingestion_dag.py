from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG(
    '1_START_Traffic_Generator',
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False
) as dag:

    # On utilise 'docker run -d' pour le mode arrière-plan
    # On injecte tes variables et ton réseau spécifique
    start_task = BashOperator(
        task_id='start_ingestion',
        bash_command=(
            'docker run -d '
            '--name traffic-generator-active '
            '--network projetfinal_smart-city-net '
            '-e KAFKA_SERVER=broker-kafka-smart-city:9092 '
            '-e TOPIC_NAME=traffic-events '
            'projetfinal-traffic-generator'
        )
    )