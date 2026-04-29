# Pipeline de Streaming Airbnb avec Apache Kafka 🚀

Ce projet simule une ingestion de données Big Data en temps réel en transformant un dataset statique Airbnb en flux continu traité par blocs.

## 🛠 Architecture
- **Producteur** : Lit un fichier CSV par blocs (chunks), nettoie les données (Pandas) et les envoie dans Kafka.
- **Topics** : 
  - `topic_airbnb` : Données de logements nettoyées.
  - `topic_timer` : Signaux de contrôle pour synchroniser les analyses.
- **Consommateur** : Réalise des statistiques en temps réel (prix moyens, répartition) par fenêtre temporelle.

## 🧰 Stack Technique
- **Apache Kafka** & **Docker**
- **Python** (Pandas, Confluent-Kafka)
- **Data Cleaning** : Gestion des nuls, conversion datetime, filtrage des Outliers (IQR).

## 🚀 Comment lancer le projet
1. Lancer l'infrastructure : `docker compose up -d`
2. Lancer le consumer : `python consumer_airbnb_stats.py`
3. Lancer le producer : `python producer_airbnb.py`