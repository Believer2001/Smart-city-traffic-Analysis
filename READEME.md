<h2 align ="center"> INTRODUCTION</h2>
<p align="justify">
Dans le cadre du développement des Smart Cities, les villes modernes déploient aujourd'hui une multitude de capteurs urbains, tels que des caméras, des capteurs IoT et des boucles magnétiques, afin de collecter en continu des données sur le trafic routier. L'enjeu majeur de cette collecte est de pouvoir transformer ces flux d'informations brutes en indicateurs exploitables pour surveiller l'état du trafic en temps réel, détecter les congestions et améliorer globalement la planification urbaine.
En tant que Data Engineer, la mission principale de ce projet consiste à concevoir et implémenter un pipeline Big Data End-to-End capable de répondre aux besoins de la municipalité. Ce système doit permettre de suivre précisément le niveau de trafic par zone et par type de voie, tout en assurant l'automatisation et la supervision de l'ensemble du flux de données.

Ce travail s'articule autour de plusieurs étapes techniques critiques :

- La génération et simulation de données réalistes issues de capteurs urbains.

- L'ingestion en temps réel via Apache Kafka.

- Le stockage dans un Data Lake sous HDFS.

- Le traitement distribué avec Apache Spark pour le calcul des KPI de mobilité.

- L'orchestration finale du pipeline avec Apache Airflow pour garantir une plateforme robuste et intelligente

</p>

---

<h2 align="center"> Architecture gobale  du projet </h2>

![architecture du projet](img/architecture.png)

---

<h2 align="center">Étape 0 : Les sources de données(Data sources) </h2>

### simulation d'un système de Smart City réel

<p align="justify">
Selon l'une des spécifications fonctionnelles de notre projet, les données que nous devons  sont des données  que vous allons recevoir en temps réel depuis les capteur d'une ville intelligente. Dans l'incapacité de recevoir d'avoir ces données réelles pour les test dans  notre cas , nous allons simuler le temps-réel en   produisant des données grâce à un script  sous un  format spécifique quasi-proche des données réels des capteurs.
</p>
<p align="justify">
Ainsi, pour  chaque évenement est un objet JSON contenant obligattoirement au minimum les champ suivants :
</p>



```json
{

"sensor_id" : "identifiant du capteur",
"road_id ": "identifiant de la route",
"road_type ": "type de route (autoroute, avenue, rue)",
"zone ": "zone géographique (quartier, secteur)",
"vehicle_count ": "nombre de véhicules détectés",
"average_speed" :" vitesse moyenne (km/h)",
"occupancy_rate" : "taux d’occupation (%)",
"event_time" : "date et heure de la mesure"
}

```
<p align="justify">
Pour générer les données, nous allons utiliser un script python. Ainsi nous devons simuler un réseau de capteurs de trafic en continue  avec plusieurs capteurs, plusieurs routes, plusieurs zones et des milliers d'événements.


Au lieu de générer les donnée de fac
</p>

Au lieu de générer les données de façon aléatoire, et de travailler avec elles , nous avons opté pour l 'utilisation d'un API publique qui fournit les données de traffic routiers de paris . 
 nous voulons  notre données  avec des  champs qui sont bien prédefinis. Pour s'aligner avec cette exigence du projet. Nous allons renommer les champs de façon et ajouter si  ce champs ma,que dans les champs enoyés par tl'API.

 Les champs emver par l'API open Data paris sont :

 ```text
 

 iu_ac : L'identifiant unique de l'unité de comptage (le capteur physique).

id_arc : L'identifiant du tronçon de route (l'arc) sur lequel circulent les véhicules.

nom_commun : Le nom de la rue ou de l'axe routier concerné.

geo_point_2d : Les coordonnées géographiques (latitude et longitude) du point de mesure.

Données de trafic (Temps Réel)

debit : Le nombre de véhicules détectés sur une période donnée (généralement l'heure précédente).

taux : Le taux d'occupation, exprimé en pourcentage, représentant le temps de présence des véhicules sur le capteur.

etat_trafic : Un indicateur qualitatif de la fluidité (ex: fluide, pré-saturé, saturé).

Informations temporelles

horodatage : La date et l'heure précises de la dernière mise à jour des données par le système de gestion du trafic.
 
 ```
 


<h2 align="center">Étape 1 : Collecte des données (Data Collection) </h2>

Ce que vous devez faire :
• Implémenter le générateur de données de trafic
• Produire les événements au format JSON
• Vérifier la cohérence des valeurs :

o vitesse réaliste
o trafic variable selon l’heure
• Documenter la structure des événements
➢ Objectif : simuler des capteurs urbains réels.

---

<h2 align="center">Étape 2 : Ingestion des données (Data Ingestion)</h2>

Étape 2 — Ingestion des données (Data Ingestion)
Les données doivent être ingérées en temps réel.
Ce que vous devez faire :
• Mettre en place une ingestion streaming avec Apache Kafka
• Créer un topic Kafka (ex. traffic-events)
• Développer un producer Kafka
• Tester l’ingestion avec un consumer
• Expliquer :
o le partitionnement
o la fréquence d’envoi
o le volume de données
➢ Objectif : gérer un flux temps réel IoT.


Pour gérer le flux  de donner ,  nous allons commencer par la création d'un   topic kafka pour dans lequel nos donneée recupérées de  l'API Open data vont être envoyées . 

![création de topic kafka pur gérer le flux de données](./)

---

<h2 align="center">
Étape 3 — Stockage des données brutes (Data Lake – Raw Zone)
</h2>

Ce que vous devez faire :
• Utiliser HDFS comme Data Lake
• Créer :
o /data/raw/traffic
• Consommer les messages Kafka et les écrire dans HDFS
• Organiser les données par date et zone
• Vérifier le stockage
➢ Objectif : construire une zone raw Smart City.


![alt text](img/pemissionHdfs.png)
![alt text](img/creeationDatalake.png)

 Nous allons utiliser PySpark (Spark Structured Streaming).

C'est la méthode standard : Spark lit le flux Kafka en temps réel, transforme les données et les écrit sur HDFS au format Parquet (plus efficace que le CSV pour le Big Data).

1. Pré-requis : Télécharger les connecteurs

Spark a besoin de connecteurs pour parler à Kafka. Assurez-vous d'avoir une connexion internet quand vous lancerez le script pour la première fois, car Spark téléchargera les fichiers .jar nécessaires.
2. Le script PySpark (processing.py)

Créez un fichier [](.\processing\spark_processor.py)

On lance le script avec : 

```bash
docker cp .\processing\spark_processor.py spark-master-smart-city:/opt/spark/
docker exec -it spark-master-smart-city spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 /opt/spark/spark_processor.py

```

./spark-submit /opt/spark/spark_processor.py
---




<h2  align="center">
Étape 4 — Traitement des données (Data Processing))
</h2>
Ce que vous devez faire :
• Utiliser Apache Spark
• Lire les données depuis /data/raw/traffic

• Calculer :
o trafic moyen par zone
o vitesse moyenne par route
o taux de congestion
• Identifier les zones à forte congestion
• Sauvegarder les résultats dans :
o /data/processed/traffic
➢ Objectif : analyser des données de mobilité.

---

<h2  align="center">
Étape 5 — Structuration analytique (Analytics Zone)
</h2>



Ce que vous devez faire :
• Sauvegarder les résultats au format Parquet
• Créer :
o /data/analytics/traffic
• Justifier le format analytique
• Vérifier les fichiers
➢ Objectif : préparer les données pour l’analyse avancée.

---



<h2  align="center" >
Étape 6 — Exploitation et visualisation
</h2>

Ce que vous devez faire :
• Définir des KPI de mobilité :
o trafic par zone
o vitesse moyenne
o taux de congestion
• Créer des dashboards dans Grafana
• Visualiser :
o évolution du trafic
o zones critiques
• Interpréter les résultats
➢ Objectif : aider à la décision urbaine.

----


<h2  align="center">
Étape 7 — Orchestration du pipeline
</h2>

Ce que vous devez faire :
• Mettre en place Apache Airflow
• Créer un DAG :
o ingestion
o traitement Spark
o validation
• Gérer les dépendances
• Lancer le pipeline
➢ Objectif : automatiser un pipeline Smart City.



```bash

/opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark/work-dir/spark_processor.py 2026-01-23



# 1. Créer le dossier parent 'results' en tant que super-utilisateur HDFS
sudo -u hdfs hdfs dfs -mkdir -p /results

# 2. Donner la propriété de ce dossier à l'utilisateur spark
sudo -u hdfs hdfs dfs -chown spark:supergroup /results

# 3. (Optionnel mais recommandé) Donner les droits complets pour être tranquille
sudo -u hdfs hdfs dfs -chmod 777 /results
```

CREATE USER "spark_user" WITH PASSWORD 'spark_user123' WITH ALL PRIVILEGES
CREATE USER "admin" WITH PASSWORD 'admin' WITH ALL PRIVILEGES




pour airflow : docker-compose run airflow-webserver airflow db init


["hdfs", "datanode"]