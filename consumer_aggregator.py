#!/usr/bin/env python3
"""
Consumer Kafka - Agrégation et stockage
Ce script calcule la température moyenne sur des intervalles de 60 secondes
et stocke les résultats dans un fichier CSV
"""

import json
import csv
import time
from kafka import KafkaConsumer
from kafka.errors import KafkaError
from datetime import datetime
from collections import defaultdict
import os

# Configuration
KAFKA_BROKER = 'localhost:9092'
TOPIC_NAME = 'weather-stream'
GROUP_ID = 'weather-aggregator-group'
AGGREGATION_WINDOW = 60  # Fenêtre d'agrégation en secondes
OUTPUT_CSV = 'weather_aggregated.csv'
BUFFER_SIZE = 10  # Nombre d'enregistrements avant écriture dans le CSV

class TemperatureAggregator:
    """
    Classe pour gérer l'agrégation des températures
    """
    
    def __init__(self, window_seconds):
        self.window_seconds = window_seconds
        self.current_window_start = None
        self.temperatures = []
        self.city = None
        self.buffer = []
        
    def add_measurement(self, city, temperature, timestamp):
        """
        Ajoute une mesure de température
        
        Args:
            city (str): Nom de la ville
            temperature (float): Température
            timestamp (int): Timestamp de la mesure
        """
        current_time = time.time()
        
        # Initialisation de la première fenêtre
        if self.current_window_start is None:
            self.current_window_start = current_time
            self.city = city
        
        # Vérifier si on doit créer une nouvelle fenêtre
        if current_time - self.current_window_start >= self.window_seconds:
            # Calcul et sauvegarde de la moyenne de la fenêtre précédente
            if self.temperatures:
                avg_result = self._calculate_average()
                self.buffer.append(avg_result)
            
            # Réinitialisation pour la nouvelle fenêtre
            self.current_window_start = current_time
            self.temperatures = []
            self.city = city
        
        # Ajout de la température à la fenêtre courante
        self.temperatures.append(temperature)
    
    def _calculate_average(self):
        """
        Calcule la température moyenne de la fenêtre courante
        
        Returns:
            dict: Résultat de l'agrégation
        """
        avg_temp = round(sum(self.temperatures) / len(self.temperatures), 2)
        window_timestamp = int(self.current_window_start)
        
        result = {
            'city': self.city,
            'average_temperature': avg_temp,
            'timestamp': window_timestamp,
            'num_measurements': len(self.temperatures),
            'min_temp': round(min(self.temperatures), 2),
            'max_temp': round(max(self.temperatures), 2)
        }
        
        return result
    
    def get_buffer(self):
        """
        Retourne le buffer actuel
        
        Returns:
            list: Liste des résultats agrégés
        """
        return self.buffer
    
    def clear_buffer(self):
        """
        Vide le buffer après écriture
        """
        self.buffer = []
    
    def get_current_stats(self):
        """
        Retourne les statistiques de la fenêtre courante
        
        Returns:
            dict: Statistiques ou None
        """
        if not self.temperatures:
            return None
        
        return {
            'count': len(self.temperatures),
            'current_avg': round(sum(self.temperatures) / len(self.temperatures), 2),
            'window_elapsed': round(time.time() - self.current_window_start, 1)
        }

def create_consumer():
    """
    Crée et retourne un consumer Kafka
    """
    try:
        consumer = KafkaConsumer(
            TOPIC_NAME,
            bootstrap_servers=[KAFKA_BROKER],
            group_id=GROUP_ID,
            auto_offset_reset='earliest',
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

def initialize_csv(filename):
    """
    Initialise le fichier CSV avec les en-têtes
    
    Args:
        filename (str): Nom du fichier CSV
    """
    file_exists = os.path.isfile(filename)
    
    if not file_exists:
        with open(filename, 'w', newline='', encoding='utf-8') as csvfile:
            fieldnames = ['city', 'average_temperature', 'timestamp', 
                         'datetime', 'num_measurements', 'min_temp', 'max_temp']
            writer = csv.DictWriter(csvfile, fieldnames=fieldnames)
            writer.writeheader()
        print(f"Fichier CSV créé: {filename}")
    else:
        print(f"Fichier CSV existant utilisé: {filename}")

def write_to_csv(filename, data_list):
    """
    Écrit les données dans le fichier CSV
    
    Args:
        filename (str): Nom du fichier CSV
        data_list (list): Liste des données à écrire
    """
    if not data_list:
        return
    
    with open(filename, 'a', newline='', encoding='utf-8') as csvfile:
        fieldnames = ['city', 'average_temperature', 'timestamp', 
                     'datetime', 'num_measurements', 'min_temp', 'max_temp']
        writer = csv.DictWriter(csvfile, fieldnames=fieldnames)
        
        for data in data_list:
            # Conversion du timestamp en datetime lisible
            data['datetime'] = datetime.fromtimestamp(data['timestamp']).strftime('%Y-%m-%d %H:%M:%S')
            writer.writerow(data)
    
    print(f"{len(data_list)} enregistrement(s) écrit(s) dans {filename}")

def display_aggregation_result(result):
    """
    Affiche le résultat d'une agrégation
    
    Args:
        result (dict): Résultat de l'agrégation
    """
    date_str = datetime.fromtimestamp(result['timestamp']).strftime('%Y-%m-%d %H:%M:%S')
    
    print(f"""
{'=' * 70}
AGRÉGATION COMPLÉTÉE
{'=' * 70}
Ville                  : {result['city']}
Température moyenne   : {result['average_temperature']}°C
Température min        : {result['min_temp']}°C
Température max        : {result['max_temp']}°C
Nombre de mesures      : {result['num_measurements']}
Fenêtre de temps       : {date_str}
{'=' * 70}
""")

def main():
    """
    Fonction principale du consumer agrégateur
    """
    print("=" * 70)
    print("KAFKA CONSUMER - Agrégation et stockage")
    print("=" * 70)
    print(f"\nFenêtre d'agrégation: {AGGREGATION_WINDOW} secondes")
    print(f"Taille du buffer: {BUFFER_SIZE} enregistrements")
    print(f"Fichier de sortie: {OUTPUT_CSV}")
    print("\nEn attente de messages... (Ctrl+C pour arrêter)\n")
    
    # Création du consumer
    consumer = create_consumer()
    if not consumer:
        return
    
    # Initialisation du CSV
    initialize_csv(OUTPUT_CSV)
    
    # Création de l'agrégateur
    aggregator = TemperatureAggregator(AGGREGATION_WINDOW)
    
    try:
        message_count = 0
        last_write_time = time.time()
        
        # Boucle de consommation des messages
        for message in consumer:
            message_count += 1
            
            # Extraction des données du message
            message_data = message.value
            city = message_data.get('city')
            temperature = message_data.get('temperature')
            timestamp = message_data.get('timestamp')
            
            # Ajout à l'agrégateur
            aggregator.add_measurement(city, temperature, timestamp)
            
            # Affichage des statistiques courantes
            stats = aggregator.get_current_stats()
            if stats:
                print(f"Message #{message_count} reçu | "
                      f"Fenêtre: {stats['count']} mesures | "
                      f"Moyenne actuelle: {stats['current_avg']}°C | "
                      f"Temps écoulé: {stats['window_elapsed']}s")
            
            # Vérification du buffer
            buffer = aggregator.get_buffer()
            if len(buffer) >= BUFFER_SIZE:
                # Écriture dans le CSV
                write_to_csv(OUTPUT_CSV, buffer)
                
                # Affichage des résultats
                for result in buffer:
                    display_aggregation_result(result)
                
                # Nettoyage du buffer
                aggregator.clear_buffer()
                last_write_time = time.time()
            
            # Écriture périodique même si le buffer n'est pas plein
            # (toutes les 5 minutes)
            if time.time() - last_write_time > 300 and len(buffer) > 0:
                write_to_csv(OUTPUT_CSV, buffer)
                for result in buffer:
                    display_aggregation_result(result)
                aggregator.clear_buffer()
                last_write_time = time.time()
    
    except KeyboardInterrupt:
        print("\n\nArrêt du consumer demandé par l'utilisateur")
        
        # Écriture des données restantes dans le buffer
        buffer = aggregator.get_buffer()
        if buffer:
            print("\nÉcriture des données restantes...")
            write_to_csv(OUTPUT_CSV, buffer)
            for result in buffer:
                display_aggregation_result(result)
    
    except Exception as e:
        print(f"\nErreur lors du traitement: {e}")
    
    finally:
        # Fermeture propre du consumer
        if consumer:
            consumer.close()
            print("Consumer fermé proprement")
        print(f"\nDonnées sauvegardées dans: {OUTPUT_CSV}")

if __name__ == '__main__':
    main()