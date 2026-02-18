import json
import os
from kafka import KafkaConsumer
from hdfs import InsecureClient
from datetime import datetime
import re







# --- Configuration ---
KAFKA_BOOTSTRAP_SERVERS = "localhost:9094"
TOPIC_NAME = "traffic-events"
HDFS_URL = "http://localhost:9870"
HDFS_USER = "hadoop"

# Mapping des noms Docker vers les ports Windows
PORT_MAP = {
    'datanode1': '9865',
    'datanode2': '9866',
    'datanode3': '9867'
}

class SmartCityHdfsClient(InsecureClient):
    def _request(self, method, url, **kwargs):
        # On intercepte la redirection (ex: http://datanode2:9864/...)
        for node, port in PORT_MAP.items():
            if node in url:
                url = re.sub(r'http://[^:/]+:9864', f'http://localhost:{port}', url)
                print(f"📡 Redirection : {node} -> localhost:{port}")
                break
        return super(SmartCityHdfsClient, self)._request(method, url, **kwargs)

# --- Initialisation ---
client = SmartCityHdfsClient(HDFS_URL, user=HDFS_USER)


"""
# =====================
# CONFIGURATION
# =====================
KAFKA_BOOTSTRAP_SERVERS = ["localhost:9094"]
TOPIC_NAME = "traffic-events"
# Port 9870 pour l'interface WebHDFS de l'hôte Windows vers Docker
HDFS_URL = "http://localhost:9870"
HDFS_USER = "hadoop"

# =====================
# INITIALISATION
# =====================
# Connexion au Data Lake HDFS
client = InsecureClient(HDFS_URL, user=HDFS_USER)

"""

# Configuration du Consumer Kafka
consumer = KafkaConsumer(
    TOPIC_NAME,
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    group_id="hdfs-storage-group",
    auto_offset_reset='earliest', # Lit depuis le début si le topic est nouveau
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

def ensure_hdfs_path(path):
    """Crée le dossier HDFS s'il n'existe pas"""
    if not client.content(path, strict=False):
        client.makedirs(path)
        print(f"📁 Dossier créé : {path}")

# =====================
# BOUCLE DE STOCKAGE
# =====================
print(f"📥 En attente de messages sur {TOPIC_NAME}...")

try:
    for message in consumer:
        data = message.value
        print(data)
        
        # 1. Extraction des métadonnées pour l'organisation
        # On utilise event_time pour la date et le champ zone
        event_date = data['event_time'].split('T')[0] # Format YYYY-MM-DD
        zone = data['zone'].replace(" ", "_")
        
        # 2. Définition du chemin organisé (Partitionnement)
        # Structure : /data/raw/traffic/YYYY-MM-DD/Zone/
        hdfs_dir = f"/data/raw/traffic/{event_date}/{zone}"
        ensure_hdfs_path(hdfs_dir)
        
        # 3. Nom du fichier unique (basé sur le sensor et le timestamp)
        filename = f"sensor_{data['sensor_id']}_{int(datetime.now().timestamp())}.json"
        hdfs_path = f"{hdfs_dir}/{filename}"
        
        # 4. Écriture dans le Data Lake
        with client.write(hdfs_path, encoding='utf-8') as writer:
            json.dump(data, writer)
            
        print(f"✅ Stocké : {hdfs_path}")

except KeyboardInterrupt:
    print("🛑 Arrêt du stockage.")
finally:
    consumer.close()