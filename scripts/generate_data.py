#!/usr/bin/env python3
"""
Générateur de données synthétiques pour tests
Crée des fichiers JSON simulant les messages Kafka
Utile pour tester sans lancer le producteur Kafka
"""

import json
import random
import os
from datetime import datetime, timedelta

# Configuration
SENSORS = [
    ("sensor_1", "Bureau"),
    ("sensor_2", "Salle_Serveur"),
    ("sensor_3", "Entrepot"),
    ("sensor_4", "Atelier"),
    ("sensor_5", "Cafeteria")
]

NORMAL_TEMPS = {
    "Bureau": 22.0,
    "Salle_Serveur": 25.0,
    "Entrepot": 18.0,
    "Atelier": 24.0,
    "Cafeteria": 21.0
}

def generate_message(sensor_id, location, timestamp):
    """Génère un message JSON réaliste"""
    base_temp = NORMAL_TEMPS[location]
    temperature = base_temp + random.gauss(0, 2.5)
    battery = random.randint(70, 100)
    
    return {
        "sensor_id": sensor_id,
        "temperature": round(temperature, 2),
        "timestamp": timestamp.isoformat() + "Z",
        "location": location,
        "battery_level": battery
    }

def generate_batch_file(num_messages=1000, output_dir="data/input"):
    """Génère un fichier JSON avec plusieurs messages"""
    os.makedirs(output_dir, exist_ok=True)
    
    timestamp = datetime.utcnow()
    messages = []
    
    for i in range(num_messages):
        sensor_id, location = random.choice(SENSORS)
        msg = generate_message(sensor_id, location, timestamp)
        messages.append(msg)
        
        # Avancer le temps de 2-3 secondes
        timestamp += timedelta(seconds=random.uniform(2, 3))
    
    # Sauvegarder
    filename = f"{output_dir}/batch_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
    with open(filename, 'w') as f:
        for msg in messages:
            f.write(json.dumps(msg) + '\n')
    
    print(f"✅ Fichier créé : {filename}")
    print(f"📊 Nombre de messages : {num_messages}")
    return filename

def generate_small_dataset():
    """Génère un petit dataset pour tests rapides"""
    print("📦 Génération dataset de test (100 messages)...")
    generate_batch_file(100)

def generate_medium_dataset():
    """Génère un dataset moyen pour démo"""
    print("📦 Génération dataset de démo (5000 messages)...")
    generate_batch_file(5000)

def generate_large_dataset():
    """Génère un gros dataset pour benchmarks"""
    print("📦 Génération dataset complet (50000 messages)...")
    generate_batch_file(50000)

if __name__ == "__main__":
    import sys
    
    print("=" * 60)
    print("🔧 GÉNÉRATEUR DE DONNÉES SYNTHÉTIQUES")
    print("=" * 60)
    print()
    
    if len(sys.argv) > 1:
        size = sys.argv[1]
        if size == "small":
            generate_small_dataset()
        elif size == "medium":
            generate_medium_dataset()
        elif size == "large":
            generate_large_dataset()
        else:
            print("❌ Taille invalide. Utilisez : small, medium, ou large")
    else:
        print("Usage : python generate_data.py [small|medium|large]")
        print()
        print("Génération par défaut (medium)...")
        generate_medium_dataset()