import time
import json
import random
import uuid
from datetime import datetime, timezone
from kafka import KafkaProducer
import os
from kafka.errors import NoBrokersAvailable




# Référentiel pour la simulation de zones et de routes
ZONES = {
    "Paris-Centre (1-4e)": [
        "Rue de Rivoli", "Pont Neuf", "Boulevard de Sébastopol", "Quai de l'Hôtel de Ville",
        "Rue Saint-Antoine", "Avenue de l'Opéra", "Quai des Orfèvres", "Rue du Louvre",
        "Boulevard Saint-Denis", "Rue Rambuteau", "Pont Marie", "Rue de la Ferronnerie",
        "Quai de la Mégisserie", "Boulevard du Palais", "Rue Vieille du Temple"
    ],
    "Paris-Rive-Gauche (5,6,7,13,14,15e)": [
        "Boulevard Saint-Germain", "Boulevard Saint-Michel", "Rue des Écoles", "Quai Anatole France",
        "Avenue de Suffren", "Rue de Vaugirard", "Boulevard Raspail", "Rue de Rennes",
        "Quai d'Orsay", "Boulevard des Invalides", "Avenue d'Italie", "Boulevard Vincent Auriol",
        "Avenue du Maine", "Rue d'Alésia", "Rue Lecourbe", "Quai de la Gare", 
        "Boulevard de l'Hôpital", "Rue de Tolbiac", "Avenue de Choisy"
    ],
    "Paris-Ouest (8,16,17e)": [
        "Avenue des Champs-Élysées", "Boulevard Haussmann", "Avenue de la Grande Armée", 
        "Avenue Franklin D. Roosevelt", "Avenue Foch", "Avenue Kléber", "Avenue de Wagram",
        "Boulevard Malesherbes", "Place de l'Étoile", "Avenue Victor Hugo", "Avenue de Versailles",
        "Boulevard Pereire", "Avenue de Villiers", "Rue de Courcelles", "Avenue Mozart"
    ],
    "Paris-Nord (9,10,18e)": [
        "Boulevard Barbès", "Rue de la Chapelle", "Boulevard de Magenta", "Rue de Lafayette",
        "Boulevard de Clichy", "Rue d'Abbeville", "Boulevard de la Chapelle", "Rue Ordener",
        "Avenue de Saint-Ouen", "Rue de Rochechouart", "Rue de Châteaudun", "Rue Pigalle",
        "Rue du Faubourg Poissonnière", "Boulevard de Rochechouart"
    ],
    "Paris-Est (11,12,19,20e)": [
        "Boulevard Voltaire", "Rue du Faubourg Saint-Antoine", "Avenue Daumesnil", 
        "Boulevard de Ménilmontant", "Rue de Belleville", "Cours de Vincennes", 
        "Boulevard Mortier", "Avenue de la République", "Quai de la Rapée", "Avenue Jean Jaurès",
        "Avenue de Flandre", "Rue des Pyrénées", "Boulevard de la Bastille", "Rue de Crimée"
    ],
    "Boulevards-des-Marechaux": [
        "Boulevard Ney", "Boulevard Macdonald", "Boulevard Sérurier", "Boulevard Davout",
        "Boulevard Soult", "Boulevard Poniatowski", "Boulevard Masséna", "Boulevard Kellermann",
        "Boulevard Jourdan", "Boulevard Brune", "Boulevard Victor", "Boulevard Suchet"
    ],
    "Peripherique": [
        "Périphérique Intérieur Nord", "Périphérique Extérieur Nord",
        "Périphérique Intérieur Sud", "Périphérique Extérieur Sud",
        "Périphérique Intérieur Est", "Périphérique Extérieur Est",
        "Périphérique Intérieur Ouest", "Périphérique Extérieur Ouest"
    ],
    "Autoroutes-A-Proximite": [
        "A1 (Entrée Nord)", "A4 (Entrée Est)", "A6 (Entrée Sud)", 
        "A10 (Radiale Sud)", "A13 (Entrée Ouest)", "A15 (Sortie Nord-Ouest)",
        "A86 Nord", "A86 Sud", "A86 Est", "A86 Ouest"
    ]
}

ROAD_TYPES = {
    # --- Zone : Autoroutes et Périphérique ---
    "A1 (Entrée Nord)": "autoroute", "A4 (Entrée Est)": "autoroute", 
    "A6 (Entrée Sud)": "autoroute", "A10 (Radiale Sud)": "autoroute", 
    "A13 (Entrée Ouest)": "autoroute", "A15 (Sortie Nord-Ouest)": "autoroute",
    "A86 Nord": "autoroute", "A86 Sud": "autoroute", "A86 Est": "autoroute", "A86 Ouest": "autoroute",
    "Périphérique Intérieur Nord": "autoroute", "Périphérique Extérieur Nord": "autoroute",
    "Périphérique Intérieur Sud": "autoroute", "Périphérique Extérieur Sud": "autoroute",
    "Périphérique Intérieur Est": "autoroute", "Périphérique Extérieur Est": "autoroute",
    "Périphérique Intérieur Ouest": "autoroute", "Périphérique Extérieur Ouest": "autoroute",

    # --- Zone : Boulevards des Maréchaux ---
    "Boulevard Ney": "avenue", "Boulevard Macdonald": "avenue", "Boulevard Sérurier": "avenue",
    "Boulevard Davout": "avenue", "Boulevard Soult": "avenue", "Boulevard Poniatowski": "avenue",
    "Boulevard Masséna": "avenue", "Boulevard Kellermann": "avenue", "Boulevard Jourdan": "avenue",
    "Boulevard Brune": "avenue", "Boulevard Victor": "avenue", "Boulevard Suchet": "avenue",

    # --- Zone : Paris-Centre (1-4e) ---
    "Rue de Rivoli": "rue", "Pont Neuf": "rue", "Boulevard de Sébastopol": "avenue",
    "Quai de l'Hôtel de Ville": "avenue", "Rue Saint-Antoine": "rue", "Avenue de l'Opéra": "avenue",
    "Quai des Orfèvres": "avenue", "Rue du Louvre": "rue", "Boulevard Saint-Denis": "avenue",
    "Rue Rambuteau": "rue", "Pont Marie": "rue", "Rue de la Ferronnerie": "rue",
    "Quai de la Mégisserie": "avenue", "Boulevard du Palais": "avenue", "Rue Vieille du Temple": "rue",

    # --- Zone : Paris-Rive-Gauche (5-15e) ---
    "Boulevard Saint-Germain": "avenue", "Boulevard Saint-Michel": "avenue", "Rue des Écoles": "rue",
    "Quai Anatole France": "avenue", "Avenue de Suffren": "avenue", "Rue de Vaugirard": "rue",
    "Boulevard Raspail": "avenue", "Rue de Rennes": "rue", "Quai d'Orsay": "avenue",
    "Boulevard des Invalides": "avenue", "Avenue d'Italie": "avenue", "Boulevard Vincent Auriol": "avenue",
    "Avenue du Maine": "avenue", "Rue d'Alésia": "rue", "Rue Lecourbe": "rue", "Quai de la Gare": "avenue",
    "Boulevard de l'Hôpital": "avenue", "Rue de Tolbiac": "rue", "Avenue de Choisy": "avenue",

    # --- Zone : Paris-Ouest (8-17e) ---
    "Avenue des Champs-Élysées": "avenue", "Boulevard Haussmann": "avenue", "Avenue de la Grande Armée": "avenue",
    "Avenue Franklin D. Roosevelt": "avenue", "Avenue Foch": "avenue", "Avenue Kléber": "avenue",
    "Avenue de Wagram": "avenue", "Boulevard Malesherbes": "avenue", "Place de l'Étoile": "avenue",
    "Avenue Victor Hugo": "avenue", "Avenue de Versailles": "avenue", "Boulevard Pereire": "avenue",
    "Avenue de Villiers": "avenue", "Rue de Courcelles": "rue", "Avenue Mozart": "avenue",

    # --- Zone : Paris-Nord (9-18e) ---
    "Boulevard Barbès": "avenue", "Rue de la Chapelle": "rue", "Boulevard de Magenta": "avenue",
    "Rue de Lafayette": "rue", "Boulevard de Clichy": "avenue", "Rue d'Abbeville": "rue",
    "Boulevard de la Chapelle": "avenue", "Rue Ordener": "rue", "Avenue de Saint-Ouen": "avenue",
    "Rue de Rochechouart": "rue", "Rue de Châteaudun": "rue", "Rue Pigalle": "rue",
    "Rue du Faubourg Poissonnière": "rue", "Boulevard de Rochechouart": "avenue",

    # --- Zone : Paris-Est (11-20e) ---
    "Boulevard Voltaire": "avenue", "Rue du Faubourg Saint-Antoine": "rue", "Avenue Daumesnil": "avenue",
    "Boulevard de Ménilmontant": "avenue", "Rue de Belleville": "rue", "Cours de Vincennes": "avenue",
    "Boulevard Mortier": "avenue", "Avenue de la République": "avenue", "Quai de la Rapée": "avenue",
    "Avenue Jean Jaurès": "avenue", "Avenue de Flandre": "avenue", "Rue des Pyrénées": "rue",
    "Boulevard de la Bastille": "avenue", "Rue de Crimée": "rue"
}

# =====================
# CONFIGURATION
# =====================


# Si la variable KAFKA_SERVER existe, on l'utilise, sinon on prend localhost:9094
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_SERVER", "localhost:9094")
TOPIC_NAME=os.getenv("TOPIC_NAME","traffic-events")

def get_producer():
    while True:
        try:
            p = KafkaProducer(
                bootstrap_servers=os.getenv("KAFKA_SERVER", "broker:9092"),
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks="all"
               # Supprime api_version pour laisser l'auto-détection

            )
            print("✅ Connecté à Kafka avec succès !")
            return p
        except NoBrokersAvailable:
            print("⏳ Kafka n'est pas encore prêt... nouvel essai dans 3s")
            time.sleep(3)

# =====================
# INITIALISATION KAFKA
# =====================

producer = get_producer()


def get_traffic_multiplier():
    now = datetime.now()
    hour = now.hour
    # Pics de trafic : Matin (7-9h) et Soir (17-19h)
    if 7 <= hour <= 9: return random.uniform(1.3, 1.6)
    elif 17 <= hour <= 19: return random.uniform(1.4, 1.7)
    elif 12 <= hour <= 14: return random.uniform(0.9, 1.2)
    elif hour >= 23 or hour <= 5: return random.uniform(0.1, 0.3)
    else: return random.uniform(0.6, 0.9)

def generate_traffic_event():
    # 1. Sélection de l'emplacement
    zone = random.choice(list(ZONES.keys()))
    road_id = random.choice(ZONES[zone])
    road_type = ROAD_TYPES.get(road_id, "rue")
    multiplier = get_traffic_multiplier()
    
    # 2. Paramètres de capacité physique par type de route
    if road_type == "autoroute":
        capacité_max = 250
        vitesse_limite = 110
    elif road_type == "avenue":
        capacité_max = 100
        vitesse_limite = 50
    else: # rue
        capacité_max = 40
        vitesse_limite = 30

    # 3. Génération du VOLUME (véhicules détectés)
    # On applique le multiplicateur temporel sur une base aléatoire
    v_count = int((random.randint(10, capacité_max)) * multiplier)
    
    # 4. Calcul de l'OCCUPATION (Réalisme : ratio volume/capacité)
    # On sature à 100% maximum
    occupancy = min(100, int((v_count / capacité_max) * 100))

    # 5. Calcul de la VITESSE (Réalisme : la vitesse chute si l'occupation monte)
    # Formule : Vitesse = Vitesse Limite * (1 - (Occupation/120)) + variation
    # On divise par 120 pour que même à 100% d'occupation, il reste un filet de circulation
    ralentissement = (occupancy / 100) * 0.8  # Jusqu'à 80% de baisse de vitesse
    avg_speed = vitesse_limite * (1 - ralentissement)
    
    # Ajout d'un bruit aléatoire pour le réalisme (+/- 5 km/h)
    avg_speed += random.uniform(-5, 5)
    avg_speed = max(4, round(avg_speed, 1)) # Minimum 4 km/h (bouchon)

    return {
        "sensor_id": f"SNSR-{random.randint(1000, 9999)}",
        "road_id": road_id,
        "road_type": road_type,
        "zone": zone,
        "vehicle_count": v_count,
        "average_speed": avg_speed,
        "occupancy_rate": occupancy,
        "event_time": datetime.now(timezone.utc).isoformat()
    }


# =====================
# BOUCLE DE GÉNÉRATION
# =====================
if __name__ == "__main__":
    print(f"🚦 Simulateur de capteurs intelligent lancé sur {TOPIC_NAME}...")
    try:
        while True:
            # 1. On génère l'événement
            event = generate_traffic_event()
            
            # 2. On récupère le multiplicateur actuel (celui que tu as défini précédemment)
            # Rappel : Matin/Soir = 1.5, Nuit = 0.2
            multiplier = get_traffic_multiplier()
            
            # 3. Envoi à Kafka
            producer.send(TOPIC_NAME, value=event)
            
            # 4. AFFICHAGE LOG
            print(f"📡 Sensor {event['sensor_id']} | Road: {event['road_id']} ({event['road_type']})")
            print(f"   📊 Speed: {event['average_speed']}km/h | Count: {event['vehicle_count']} | Occ: {event['occupancy_rate']}%")
            print("-" * 50)
            
            # 5. CONTRÔLE DE LA FRÉQUENCE (Logique adaptative)
            # Si multiplier = 1.5 (Heure de pointe) -> sleep = 0.1s (Envoi rapide)
            # Si multiplier = 0.2 (Nuit) -> sleep = 2.5s (Envoi lent)
            base_delay = 0.5  # Délai de base en secondes
            adaptive_delay = base_delay / multiplier
            
            time.sleep(adaptive_delay) 

    except KeyboardInterrupt:
        print("\n🛑 Arrêt du simulateur.")
        producer.flush()
        producer.close()