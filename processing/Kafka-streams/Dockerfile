# On utilise directement une image légère avec uniquement le JRE 21
FROM eclipse-temurin:21-jre-jammy
WORKDIR /app

# On copie le JAR qui a été généré localement sur ton PC vers l'image
# Assure-toi que le nom correspond au résultat de ton 'mvn package'
COPY target/Kafka-streams-1.0-SNAPSHOT.jar /app/streaming-app.jar

# Variables d'environnement (seront écrasées par le docker-compose)
ENV KAFKA_BOOTSTRAP_SERVERS="kafka:9092"
ENV INFLUXDB_URL="http://influxdb:8086"
ENV KAFKA_STREAMS_STATE_DIR="/tmp/kafka-streams"

# Commande de lancement
ENTRYPOINT ["java", "-XX:+UseContainerSupport", "-XX:MaxRAMPercentage=75.0", "-jar", "/app/streaming-app.jar"]