from confluent_kafka import Consumer
import json

# Configuration du Consumer
conf = {
    'bootstrap.servers': "localhost:9092",
    'group.id': "group_monitor_transport",
    'auto.offset.reset': 'earliest'
}

consumer = Consumer(conf)

# On s'abonne aux deux topics
consumer.subscribe(['topic_meteo', 'topic_trafic'])

print("--- 🟢 Monitoring Transport & Météo lancé ---")

try:
    while True:
        msg = consumer.poll(1.0) # Attente d'un message
        if msg is None:
            continue
        if msg.error():
            print(f"Erreur: {msg.error()}")
            continue

        # Récupération des données
        data = json.loads(msg.value().decode('utf-8'))
        topic = msg.topic()

        if topic == 'topic_meteo':
            print(f"🌤️ [METEO] Ville: {data['ville']} | Temp: {data['temperature']}°C | Humidité: {data['humidite']}%")
        
        elif topic == 'topic_trafic':
            print(f"🚌 [TRAFIC] Ligne {data['ligne']} ({data['arret']}) | Passagers: {data['nombre_passagers']} | Temp constatée: {data.get('temperature', 'N/A')}°C")

except KeyboardInterrupt:
    print("--- 🔴 Arrêt du monitoring ---")
finally:
    consumer.close()