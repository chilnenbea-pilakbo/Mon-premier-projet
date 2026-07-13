# weather_producer.py
"""
Producteur Kafka pour les données météo
Récupère les données depuis OpenWeatherMap et les envoie à Kafka
"""

import json
import time
import requests
from kafka import KafkaProducer
from datetime import datetime
from config import Config
import logging

# Configuration du logging
logging.basicConfig(level=logging.INFO, 
                   format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class WeatherDataProducer:
    """
    Classe pour collecter les données météo et les envoyer à Kafka
    """
    
    def __init__(self):
        """
        Initialisation du producteur Kafka et configuration
        """
        # Initialisation du producteur Kafka
        self.producer = KafkaProducer(
            bootstrap_servers=Config.KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v, default=str).encode('utf-8'),
            key_serializer=lambda v: v.encode('utf-8') if v else None,
            acks='all',  # Attendre la confirmation que le message est bien reçu
            retries=3    # Réessayer en cas d'échec
        )
        
        self.api_key = Config.OPENWEATHER_API_KEY
        self.topic = Config.KAFKA_TOPIC_WEATHER
        self.cities = Config.CITIES
        
        logger.info("Producteur météo initialisé avec succès")
    
    def fetch_weather_data(self, lat, lon):
        """
        Récupère les données météo pour une localisation donnée
        
        Args:
            lat (float): Latitude
            lon (float): Longitude
        
        Returns:
            dict: Données météo formatées
        """
        try:
            # Appel à l'API OpenWeatherMap
            url = f"http://api.openweathermap.org/data/2.5/weather"
            params = {
                'lat': lat,
                'lon': lon,
                'appid': self.api_key,
                'units': 'metric'  # Pour avoir les températures en Celsius
            }
            
            response = requests.get(url, params=params)
            response.raise_for_status()  # Lève une exception si erreur HTTP
            data = response.json()
            
            # Formatage des données pertinentes
            weather_data = {
                'timestamp': datetime.now().isoformat(),
                'location': {
                    'lat': lat,
                    'lon': lon,
                    'city': self.get_city_name(lat, lon)
                },
                'temperature': data['main']['temp'],
                'humidity': data['main']['humidity'],
                'pressure': data['main']['pressure'],
                'weather_description': data['weather'][0]['description'],
                'wind_speed': data['wind']['speed'],
                'clouds': data['clouds']['all'],
                'rain': data.get('rain', {}).get('1h', 0),  # Pluie sur 1h si disponible
                'source': 'OpenWeatherMap'
            }
            
            logger.info(f"Données météo récupérées pour {weather_data['location']['city']}")
            return weather_data
            
        except requests.exceptions.RequestException as e:
            logger.error(f"Erreur lors de l'appel API: {e}")
            return None
        except KeyError as e:
            logger.error(f"Erreur dans le format des données: {e}")
            return None
    
    def get_city_name(self, lat, lon):
        """
        Trouve le nom de la ville le plus proche
        """
        for city in self.cities:
            if abs(city['lat'] - lat) < 0.1 and abs(city['lon'] - lon) < 0.1:
                return city['name']
        return f"Location_{lat}_{lon}"
    
    def send_to_kafka(self, data):
        """
        Envoie les données à Kafka
        
        Args:
            data (dict): Données à envoyer
        """
        try:
            # Utilise la ville comme clé pour le partitionnement Kafka
            key = data['location']['city']
            
            future = self.producer.send(
                self.topic,
                key=key,
                value=data
            )
            
            # Attend la confirmation (avec timeout)
            result = future.get(timeout=10)
            logger.info(f"Message envoyé à Kafka: partition {result.partition}, offset {result.offset}")
            
        except Exception as e:
            logger.error(f"Erreur lors de l'envoi à Kafka: {e}")
    
    def run(self, interval_minutes=30):
        """
        Boucle principale de collecte des données
        
        Args:
            interval_minutes (int): Intervalle entre chaque collecte
        """
        logger.info(f"Démarrage de la collecte toutes les {interval_minutes} minutes")
        
        while True:
            try:
                # Collecte pour chaque ville
                for city in self.cities:
                    logger.info(f"Collecte pour {city['name']}...")
                    data = self.fetch_weather_data(city['lat'], city['lon'])
                    
                    if data:
                        self.send_to_kafka(data)
                    
                    # Petite pause entre les appels API pour ne pas surcharger
                    time.sleep(2)
                
                # Attend l'intervalle spécifié avant la prochaine collecte
                logger.info(f"Collecte terminée. Prochaine collecte dans {interval_minutes} minutes")
                time.sleep(interval_minutes * 60)
                
            except KeyboardInterrupt:
                logger.info("Arrêt demandé par l'utilisateur")
                break
            except Exception as e:
                logger.error(f"Erreur dans la boucle principale: {e}")
                time.sleep(60)  # Attend 1 minute avant de réessayer
        
        # Fermeture propre du producteur
        self.producer.close()
        logger.info("Producteur fermé")

if __name__ == "__main__":
    # Test rapide
    producer = WeatherDataProducer()
    
    # Pour tester avec une seule collecte
    # for city in Config.CITIES:
    #     data = producer.fetch_weather_data(city['lat'], city['lon'])
    #     if data:
    #         print(json.dumps(data, indent=2))
    #         producer.send_to_kafka(data)
    
    # Pour lancer la collecte continue
    producer.run(interval_minutes=30)  # Collecte toutes les 30 minutes
