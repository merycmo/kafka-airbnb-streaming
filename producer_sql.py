import psycopg2
import json
import pandas as pd
from confluent_kafka import Producer

def extract_sql_to_kafka():
    # Configuration Kafka
    producer = Producer({'bootstrap.servers': "kafka:9092"}) 
    
    try:
        # Connexion directe avec psycopg2
        conn = psycopg2.connect(
        dbname="transport_meteo",
    user="user_kafka",
    password="pass_kafka",
    host="db",  
    port="5432"
)
        
        query = """
        SELECT tb.date, tb.ligne, tb.arret, tb.nombre_passagers, m.temperature
        FROM trafic_bus tb
        JOIN meteo m ON tb.date = m.date;
        """
        
        # On utilise pandas avec la connexion directe
        df = pd.read_sql(query, conn)
        
        for index, row in df.iterrows():
            message = row.to_dict()
            message['date'] = str(message['date'])
            producer.produce('topic_trafic', json.dumps(message).encode('utf-8'))
        
        producer.flush()
        print(f"{len(df)} lignes envoyées vers topic_trafic")
        conn.close()

    except Exception as e:
        print(f"Erreur : {e}")

if __name__ == "__main__":
    extract_sql_to_kafka()