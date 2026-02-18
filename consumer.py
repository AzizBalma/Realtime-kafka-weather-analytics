#!/usr/bin/env python3
"""
Consumer Kafka - Traitement streaming temps réel
Ce script lit les messages du topic 'weather-stream' et applique un filtre
pour afficher le statut de la température
"""

import json
from kafka import KafkaConsumer
from kafka.errors import KafkaError
from datetime import datetime

# Configuration
KAFKA_BROKER = 'localhost:9092'
TOPIC_NAME = 'weather-stream'
GROUP_ID = 'weather-consumer-group'
TEMPERATURE_THRESHOLD = 30  # Seuil de température élevée

def create_consumer():
    """
    Crée et retourne un consumer Kafka
    """
    try:
        consumer = KafkaConsumer(
            TOPIC_NAME,
            bootstrap_servers=[KAFKA_BROKER],
            group_id=GROUP_ID,
            auto_offset_reset='earliest',  # Lire depuis le début si nouveau consumer
            enable_auto_commit=True,
            auto_commit_interval_ms=1000,
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )
        print(f"Consumer Kafka connecté au broker: {KAFKA_BROKER}")
        print(f"Abonné au topic: {TOPIC_NAME}")
        print(f"Consumer Group ID: {GROUP_ID}")
        return consumer
    except KafkaError as e:
        print(f"Erreur de connexion à Kafka: {e}")
        return None

def analyze_temperature(temperature):
    """
    Analyse la température et retourne le statut
    
    Args:
        temperature (float): Température en Celsius
    
    Returns:
        str: Statut de la température
    """
    if temperature > TEMPERATURE_THRESHOLD:
        return "Température élevée"
    else:
        return "Température normale"

def format_message(message_data, offset, partition):
    """
    Formate le message pour l'affichage
    
    Args:
        message_data (dict): Données du message
        offset (int): Offset du message
        partition (int): Partition du message
    
    Returns:
        str: Message formaté
    """
    city = message_data.get('city', 'N/A')
    temperature = message_data.get('temperature', 0)
    humidity = message_data.get('humidity', 0)
    timestamp = message_data.get('timestamp', 0)
    
    # Conversion du timestamp en date lisible
    date_str = datetime.fromtimestamp(timestamp).strftime('%Y-%m-%d %H:%M:%S')
    
    # Analyse de la température
    status = analyze_temperature(temperature)
    
    # Formatage du message
    output = f"""
{'=' * 70}
NOUVEAU MESSAGE REÇU
{'=' * 70}
Ville        : {city}
Température  : {temperature}°C
Humidité     : {humidity}%
Timestamp    : {date_str}
Partition    : {partition}
Offset       : {offset}

{status}
{'=' * 70}
"""
    return output

def main():
    """
    Fonction principale du consumer
    """
    print("=" * 70)
    print("KAFKA CONSUMER - Traitement streaming temps réel")
    print("=" * 70)
    print(f"\nSeuil de température élevée: {TEMPERATURE_THRESHOLD}°C")
    print("\nEn attente de messages... (Ctrl+C pour arrêter)\n")
    
    # Création du consumer
    consumer = create_consumer()
    if not consumer:
        return
    
    try:
        message_count = 0
        
        # Boucle de consommation des messages
        for message in consumer:
            message_count += 1
            
            # Extraction des données du message
            message_data = message.value
            offset = message.offset
            partition = message.partition
            
            # Affichage du message formaté
            formatted_output = format_message(message_data, offset, partition)
            print(formatted_output)
            
            # Statistiques
            print(f"Total de messages traités: {message_count}\n")
    
    except KeyboardInterrupt:
        print("\n\nArrêt du consumer demandé par l'utilisateur")
    
    except Exception as e:
        print(f"\nErreur lors du traitement: {e}")
    
    finally:
        # Fermeture propre du consumer
        if consumer:
            consumer.close()
            print("Consumer fermé proprement")

if __name__ == '__main__':
    main()