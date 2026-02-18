# Image légère
FROM python:3.9-slim

WORKDIR /app

# Installation de la dépendance
RUN pip install kafka-python

# Copie du script (nomme ton fichier generator.py par exemple)
COPY generator.py .

# Utilisation de variables d'environnement pour plus de flexibilité
ENV KAFKA_SERVER="broker:9092"
ENV TOPIC_NAME="traffic-events"

# Lancement avec -u pour voir les logs immédiatement dans Docker Desktop
CMD ["python", "-u", "generator.py"]