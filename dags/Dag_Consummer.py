from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import json
import re
from kafka import KafkaConsumer
from hdfs import InsecureClient

# --- Configuration ---
HDFS_URL = "http://localhost:9870"
HDFS_USER = "hadoop"
TOPIC_NAME = "traffic-events"
PORT_MAP = {'datanode1': '9865', 'datanode2': '9866', 'datanode3': '9867'}

class SmartCityHdfsClient(InsecureClient):
    def _request(self, method, url, **kwargs):
        for node, port in PORT_MAP.items():
            if node in url:
                url = re.sub(r'http://[^:/]+:9864', f'http://localhost:{port}', url)
                break
        return super(SmartCityHdfsClient, self)._request(method, url, **kwargs)

def consume_and_store_to_hdfs():
    client = SmartCityHdfsClient(HDFS_URL, user=HDFS_USER)
    
    # Stratégie Micro-Batch : on consomme jusqu'à épuisement ou timeout
    consumer = KafkaConsumer(
        TOPIC_NAME,
        bootstrap_servers=["broker:9094"],
        auto_offset_reset='earliest',
        enable_auto_commit=True,
        group_id="airflow-microbatch-group",
        value_deserializer=lambda x: json.loads(x.decode('utf-8')),
        # Crucial : s'arrête si aucun message pendant 5s (le lot est fini)
        consumer_timeout_ms=5000 
    )

    count = 0
    print(f"📥 Début du micro-batch à {datetime.now()}")

    for message in consumer:
        data = message.value
        event_date = data['event_time'].split('T')[0]
        zone = data['zone'].replace(" ", "_")
        
        hdfs_dir = f"/data/raw/traffic/{event_date}/{zone}"
        
        # Création du dossier si nécessaire
        if not client.content(hdfs_dir, strict=False):
            client.makedirs(hdfs_dir)
            
        filename = f"batch_{data['sensor_id']}_{datetime.now().strftime('%H%M%S_%f')}.json"
        hdfs_path = f"{hdfs_dir}/{filename}"
        
        with client.write(hdfs_path, encoding='utf-8') as writer:
            json.dump(data, writer)
        
        count += 1
        # Optionnel : Limiter la taille d'un batch pour éviter les tâches trop longues
        if count >= 5000:
            print("🚀 Limite de batch (5000) atteinte. Fermeture.")
            break
    
    print(f"✅ Micro-batch terminé : {count} messages stockés.")
    consumer.close()

# --- Définition du DAG ---
default_args = {
    'owner': 'airflow',
    'start_date': datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': timedelta(minutes=1),
}


with DAG(
    'kafka_to_hdfs_microbatch',
    default_args=default_args,
    schedule_interval=timedelta(minutes=10),
    catchup=False,
    params={}, # Assure-toi que c'est bien un dictionnaire ici
) as dag:
    task_ingestion = PythonOperator(
        task_id='ingest_traffic_batch',
        python_callable=consume_and_store_to_hdfs
    )