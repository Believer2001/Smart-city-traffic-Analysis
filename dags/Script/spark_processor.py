from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, when
import sys 
from datetime import datetime
from pyspark.sql import functions as F
import urllib.request

# 1. Initialisation de la Session Spark
spark = SparkSession.builder \
    .appName("SmartCityTrafficAnalysis") \
    .master("spark://spark-master:7077") \
    .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020") \
    .getOrCreate()

# 2. Gestion de la date (Argument sys.argv)
if len(sys.argv) > 1:
    date_today = sys.argv[1]
else:
    date_today = datetime.now().strftime("%Y-%m-%d")

print(f"🚀 Traitement des données pour la date : {date_today}")

# 3. Lecture des données
path = f"hdfs://namenode:8020/data/raw/traffic/{date_today}/*/*.json"
raw_df = spark.read.json(path)

# Vérification rapide si le lot est vide
if raw_df.count() == 0:
    print("⚠️ Aucun message trouvé pour cette date. Arrêt du script.")
    spark.stop()
    sys.exit()

# 4. Transformations
analysis_df = raw_df.groupBy("zone", "road_id").agg(
    avg("vehicle_count").alias("avg_traffic_zone"),
    avg("average_speed").alias("avg_speed_road")
)

processed_df = raw_df.withColumn(
    "congestion_level", 
    when(col("occupancy_rate") > 80, "High")
    .when(col("occupancy_rate") > 50, "Medium")
    .otherwise("Low")
)

#======================================= envoi des donner vers influx ==============================
# --- Préparation des KPI ---
current_ts = F.current_timestamp()

kpi_influx = processed_df.groupBy("zone").agg(
    F.avg("average_speed").alias("vitesse_moyenne"),
    F.avg("occupancy_rate").alias("taux_occupation"),
    F.count(F.when(F.col("congestion_level") == "High", True)).alias("routes_critiques")
).withColumn("time_col", current_ts) # J'utilise time_col pour éviter les mots réservés

kpi_influx.show()

def send_to_influx(partition):
    import urllib.request # Import local pour être sûr
    
    # URL InfluxDB 1.8 avec tes identifiants
    url = "http://influxdb:8086/write?db=smart_city&u=admin&p=admin123"

    for row in partition:
        try:
            # Préparation des données
            zone_tag = row.zone.replace(" ", "_")
            # row.time_col correspond au nom utilisé dans ton withColumn
            ts_ns = int(row.time_col.timestamp() * 1e9)
            
            line = (
                f"traffic_kpi,zone={zone_tag} "
                f"vitesse={float(row.vitesse_moyenne)},"
                f"occupation={float(row.taux_occupation)},"
                f"alertes={int(row.routes_critiques)} "
                f"{ts_ns}"
            ).encode('utf-8') # On transforme la string en bytes pour l'envoi réseau

            # Création de la requête POST
            req = urllib.request.Request(url, data=line, method='POST')
            
            # Envoi effectif
            with urllib.request.urlopen(req) as response:
                if response.status != 204:
                    print(f"Erreur Influx: {response.status}")
                    
        except Exception as e:
            print(f"⚠️ Erreur lors de l'envoi : {e}")

# Exécution
kpi_influx.foreachPartition(send_to_influx)



# 5. Gestion du système de fichiers HDFS (Via Gateway JVM)
sc = spark.sparkContext
Path = sc._gateway.jvm.org.apache.hadoop.fs.Path
FileSystem = sc._gateway.jvm.org.apache.hadoop.fs.FileSystem
FsPermission = sc._gateway.jvm.org.apache.hadoop.fs.permission.FsPermission
Conf = sc._jsc.hadoopConfiguration()

output_path = "hdfs://namenode:8020/results/processed/traffic"
fs = FileSystem.get(Conf)

# --- CORRECTION DES OBJETS JAVA PATH ---
hadoop_output_path = Path(output_path)

if fs.exists(hadoop_output_path):
    print(f"✅ Le dossier {output_path} existe déjà. Ajout des données...")
else:
    print(f"📂 Le dossier {output_path} n'existe pas. Création en cours...")
    # On utilise obligatoirement l'objet hadoop_output_path ici
    fs.mkdirs(hadoop_output_path)
    
    # Application des permissions 777 pour éviter les futurs AccessControlException
    fs.setPermission(hadoop_output_path, FsPermission.valueOf("-rwxrwxrwx"))
    print(f"INFO: Dossier créé avec succès (Permissions rwxrwxrwx)")

# 6. Sauvegarde vers HDFS
processed_df.write \
    .mode("append") \
    .partitionBy("zone") \
    .parquet(output_path)

# --- AFFICHAGE ---
print("\n📊 --- APERÇU DES DONNÉES TRAITÉES (HDFS) ---")
processed_df.select("zone", "road_id", "occupancy_rate", "congestion_level").show(10)

print("📈 --- RÉSUMÉ DE L'ANALYSE (MOYENNES) ---")
analysis_df.show()

print(f"✅ Lot terminé. Données ajoutées dans : {output_path}")




## envoi des donner dans  influx db :

spark.stop()