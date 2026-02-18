#!/usr/bin/env python3
"""
Producer Kafka - Collecte des données météo
Ce script interroge l'API OpenWeatherMap toutes les 10 secondes
et publie les données dans le topic Kafka 'weather-stream'
"""

import json
import time
import requests
from kafka import KafkaProducer
from kafka.errors import KafkaError
import os
from dotenv import load_dotenv
from datetime import datetime

# Chargement des variables d'environnement
load_dotenv()

# Configuration
KAFKA_BROKER = 'localhost:9092'
TOPIC_NAME = 'weather-stream'
API_KEY = os.getenv('OPENWEATHER_API_KEY')
CITY = os.getenv('CITY', 'Dakar')
API_URL = f'https://api.openweathermap.org/data/2.5/weather'

def create_producer():
    """
    Crée et retourne un producer Kafka
    """
    try:
        producer = KafkaProducer(
            bootstrap_servers=[KAFKA_BROKER],
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            acks='all',  # Attendre confirmation de tous les replicas
            retries=3,
            max_in_flight_requests_per_connection=1
        )
        print(f"Producer Kafka connecté au broker: {KAFKA_BROKER}")
        return producer
    except KafkaError as e:
        print(f"Erreur de connexion à Kafka: {e}")
        return None

def fetch_weather_data(city):
    """
    Interroge l'API OpenWeatherMap pour récupérer les données météo
    
    Args:
        city (str): Nom de la ville
    
    Returns:
        dict: Données météo ou None en cas d'erreur
    """
    try:
        params = {
            'q': city,
            'appid': API_KEY,
            'units': 'metric'  # Pour avoir la température en Celsius
        }
        
        response = requests.get(API_URL, params=params, timeout=10)
        response.raise_for_status()
        
        data = response.json()
        
        # Extraction des données pertinentes
        weather_event = {
            'city': city,
            'temperature': round(data['main']['temp'], 2),
            'humidity': data['main']['humidity'],
            'timestamp': int(time.time())
        }
        
        return weather_event
    
    except requests.exceptions.RequestException as e:
        print(f"Erreur lors de la récupération des données météo: {e}")
        return None
    except KeyError as e:
        print(f"Erreur de parsing des données: {e}")
        return None

def send_to_kafka(producer, topic, event):
    """
    Envoie un événement au topic Kafka
    
    Args:
        producer: Instance du KafkaProducer
        topic (str): Nom du topic
        event (dict): Données à envoyer
    """
    try:
        future = producer.send(topic, value=event)
        # Attendre la confirmation
        record_metadata = future.get(timeout=10)
        
        print(f"Message envoyé - Topic: {record_metadata.topic}, "
              f"Partition: {record_metadata.partition}, "
              f"Offset: {record_metadata.offset}")
        print(f"  Données: {event}")
        
    except KafkaError as e:
        print(f"Erreur lors de l'envoi du message: {e}")

def main():
    """
    Fonction principale du producer
    """
    print("=" * 60)
    print("KAFKA PRODUCER - Collecte des données météo")
    print("=" * 60)
    
    # Vérification de la clé API
    if not API_KEY or API_KEY == 'YOUR_API_KEY':
        print("ERREUR: Clé API OpenWeatherMap non configurée!")
        print("Modifiez le fichier .env et ajoutez votre clé API")
        return
    
    # Création du producer
    producer = create_producer()
    if not producer:
        return
    
    print(f"\nVille surveillée: {CITY}")
    print(f"Topic Kafka: {TOPIC_NAME}")
    print(f"Fréquence: toutes les 10 secondes")
    print("\nDémarrage de la collecte... (Ctrl+C pour arrêter)\n")
    
    try:
        iteration = 0
        while True:
            iteration += 1
            timestamp_str = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
            print(f"\n[{timestamp_str}] Itération #{iteration}")
            
            # Récupération des données météo
            weather_data = fetch_weather_data(CITY)
            
            if weather_data:
                # Envoi vers Kafka
                send_to_kafka(producer, TOPIC_NAME, weather_data)
            
            # Attendre 10 secondes avant la prochaine collecte
            time.sleep(10)
    
    except KeyboardInterrupt:
        print("\n\nArrêt du producer demandé par l'utilisateur")
    
    finally:
        # Fermeture propre du producer
        if producer:
            producer.flush()
            producer.close()
            print("Producer fermé proprement")

if __name__ == '__main__':
    main()