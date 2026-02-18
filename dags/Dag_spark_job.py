from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from datetime import datetime, timedelta

# --- Configuration ---
# On récupère la date d'exécution pour la passer en argument au script Spark
execution_date = "{{ ds }}" 

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_failed': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'spark_traffic_analysis_to_influx',
    default_args=default_args,
    description='Analyse les logs HDFS avec Spark et envoie les KPI vers InfluxDB',
    schedule_interval='@daily', # Ou toutes les heures selon tes besoins
    catchup=False
) as dag:

    # Task : Exécution du script PySpark
    analyze_traffic = SparkSubmitOperator(
        task_id='spark_process_traffic',
        application='/usr/local/airflow/dags/scripts/spark_traffic_analysis.py', # Chemin vers ton fichier .py
        name='SmartCityTrafficAnalysis',
        conn_id='spark_default',
        # Passage de la date en argument (sys.argv[1])
        application_args=[execution_date],
        conf={
            "spark.master": "spark://spark-master:7077",
            "spark.hadoop.fs.defaultFS": "hdfs://namenode:8020"
        },
        verbose=True
    )