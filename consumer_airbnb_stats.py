from confluent_kafka import Consumer
import json

conf = {
    'bootstrap.servers': "localhost:9092",
    'group.id': "airbnb_analytics_group",
    'auto.offset.reset': 'earliest'
}

consumer = Consumer(conf)
consumer.subscribe(['topic_airbnb', 'topic_timer'])

# Variables pour stocker les stats du bloc en cours
current_prices = []
count_by_room = {}

print("--- 📊 Analyse Airbnb en temps réel lancée ---")

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None: continue
        
        topic = msg.topic()
        data = json.loads(msg.value().decode('utf-8'))

        if topic == 'topic_timer':
            if data['status'] == 'START':
                print(f"\n🚀 Début du traitement du Bloc {data['block']}...")
                current_prices = []
                count_by_room = {}
            
            elif data['status'] == 'END':
                # Calcul des stats à la fin du bloc
                avg_price = sum(current_prices) / len(current_prices) if current_prices else 0
                print(f"✅ Fin du Bloc {data['block']}")
                print(f"📈 Prix moyen : {avg_price:.2f} €")
                print(f"🏠 Types de logements : {count_by_room}")

        elif topic == 'topic_airbnb':
            # Accumulation des données pour le bloc
            price = data.get('price', 0)
            room_type = data.get('room_type', 'Unknown')
            
            current_prices.append(price)
            count_by_room[room_type] = count_by_room.get(room_type, 0) + 1

except KeyboardInterrupt:
    print("Arrêt de l'analyse.")
finally:
    consumer.close()