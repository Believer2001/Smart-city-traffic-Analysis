from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG(
    '2_STOP_Traffic_Generator',
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False
) as dag:

    # 'rm -f' arrête le conteneur et le supprime immédiatement
    # Cela permet de pouvoir relancer le START juste après sans erreur de nom
    stop_task = BashOperator(
        task_id='stop_ingestion',
        bash_command='docker rm -f traffic-generator-active'
    )