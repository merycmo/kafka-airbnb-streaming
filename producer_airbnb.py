import pandas as pd
import json
import time
from confluent_kafka import Producer

# Configuration du Producer
conf = {'bootstrap.servers': 'localhost:9092'}
producer = Producer(conf)

def delivery_report(err, msg):
    if err is not None:
        print(f"Message non livré : {err}")

def clean_and_push():
    file_path = "TP2 - listings.csv"
    chunk_size = 1000
    block_id = 1

    print(f"🚀 Démarrage du streaming Airbnb depuis {file_path}")

    # Lecture par blocs de 1000
    for chunk in pd.read_csv(file_path, chunksize=chunk_size):
        
        # --- SIGNAL TIMER : Début de bloc ---
        timer_start = {"status": "START", "block": block_id, "timestamp": time.time()}
        producer.produce('topic_timer', json.dumps(timer_start).encode('utf-8'))

        # --- NETTOYAGE (Ton code TP) ---
        # Étape 1 & 2
        chunk['reviews_per_month'] = chunk['reviews_per_month'].fillna(0)
        chunk.dropna(subset=['last_review'], inplace=True)
        chunk['last_review'] = pd.to_datetime(chunk['last_review'], errors='coerce')
        
        # Étape 6 : Filtrage Outliers (basé sur le bloc actuel)
        q1 = chunk['price'].quantile(0.25)
        q3 = chunk['price'].quantile(0.75)
        iqr = q3 - q1
        chunk_clean = chunk[(chunk['price'] >= q1 - 1.5 * iqr) & (chunk['price'] <= q3 + 1.5 * iqr)]

        print(f"📦 Bloc {block_id} : {len(chunk_clean)} lignes propres prêtes à l'envoi.")

        # --- ENVOI DES DONNÉES ---
        for _, row in chunk_clean.iterrows():
            # Conversion de la ligne en dictionnaire JSON
            data = row.to_dict()
            data['last_review'] = str(data['last_review']) # Kafka n'aime pas le format date
            
            producer.produce(
                'topic_airbnb', 
                json.dumps(data).encode('utf-8'),
                callback=delivery_report
            )
        
        producer.flush() # S'assurer que tout est envoyé

        # --- SIGNAL TIMER : Fin de bloc ---
        timer_end = {"status": "END", "block": block_id, "timestamp": time.time()}
        producer.produce('topic_timer', json.dumps(timer_end).encode('utf-8'))
        
        print(f"✅ Bloc {block_id} envoyé. Attente avant le prochain lot (simulation '1 semaine')...")
        
        # Simulation du temps (ici 10 secondes pour tester, au lieu d'une semaine réelle)
        time.sleep(10) 
        block_id += 1

if __name__ == "__main__":
    try:
        clean_and_push()
    except KeyboardInterrupt:
        print("Arrêt du producteur.")