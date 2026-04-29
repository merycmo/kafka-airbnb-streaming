import requests
import json
import schedule
import time
import os
from datetime import datetime
from dotenv import load_dotenv
from confluent_kafka import Producer

load_dotenv()

# Configuration Kafka et API
API_KEY = os.getenv("OPENWEATHER_API_KEY")
CITY = "Casablanca"
URL = f"https://api.openweathermap.org/data/2.5/weather?q={CITY}&appid={API_KEY}&units=metric"
KAFKA_CONF = {'bootstrap.servers': "localhost:9093"}
TOPIC_NAME = 'topic_meteo'

producer = Producer(KAFKA_CONF)

def delivery_report(err, msg):
    if err is not None:
        print(f"Échec : {err}")
    else:
        print(f"Succès : Envoyé à {msg.topic()} [{msg.partition()}]")

def collect_and_send():
    response = requests.get(URL)
    if response.status_code == 200:
        data = response.json()
        
        # Extraction (comme dans ton TP)
        weather_data = {
            "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "ville": data["name"],
            "temperature": data["main"]["temp"],
            "description": data["weather"][0]["description"],
            "source": "api_weather"
        }
        
        # ENVOI VERS KAFKA (à la place du CSV)
        producer.produce(
            TOPIC_NAME, 
            json.dumps(weather_data).encode('utf-8'), 
            callback=delivery_report
        )
        producer.flush()
        print(f"Données envoyées à Kafka : {weather_data}")
    else:
        print("Erreur API:", response.status_code)

# On réduit à 10 secondes pour le test au lieu d'une heure
schedule.every(10).seconds.do(collect_and_send)

print("Lancement du Producer Météo...")
while True:
    schedule.run_pending()
    time.sleep(1)