# fires_producer.py
"""
Producteur Kafka pour les données d'incendies
Utilise l'API NASA FIRMS pour détecter les feux actifs
"""

import json
import time
import requests
from kafka import KafkaProducer
from datetime import datetime, timedelta
from config import Config
import logging

logging.basicConfig(level=logging.INFO, 
                   format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class FiresDataProducer:
    """
    Classe pour collecter les données d'incendies et les envoyer à Kafka
    """
    
    def __init__(self):
        """
        Initialisation du producteur Kafka
        """
        self.producer = KafkaProducer(
            bootstrap_servers=Config.KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v, default=str).encode('utf-8'),
            key_serializer=lambda v: v.encode('utf-8') if v else None,
            acks='all',
            retries=3
        )
        
        self.api_key = Config.NASA_FIRMS_API_KEY
        self.topic = Config.KAFKA_TOPIC_FIRES
        self.bounds = Config.BASSIN_CONGO_BOUNDS
        
        logger.info("Producteur incendies initialisé avec succès")
    
    def fetch_fires_data(self):
        """
        Récupère les données d'incendies depuis NASA FIRMS
        
        Returns:
            list: Liste des incendies détectés
        """
        try:
            # API NASA FIRMS pour les feux actifs (MODIS)
            # Documentation: https://firms.modaps.eosdis.nasa.gov/api/
            
            # Date du jour (format requis par l'API)
            today = datetime.now().strftime('%Y-%m-%d')
            
            # Construction de l'URL
            url = "https://firms.modaps.eosdis.nasa.gov/api/area/csv/"
            
            # Paramètres de la requête
            params = {
                'api_key': self.api_key,
                'source': 'MODIS_NRT',  # Données en temps réel
                'area': self._format_bounds(),  # Zone d'intérêt
                'day': today  # Données du jour
            }
            
            logger.info(f"Requête NASA FIRMS: {url}")
            response = requests.get(url, params=params)
            response.raise_for_status()
            
            # Traitement des données CSV
            fires = self._process_fires_data(response.text)
            
            logger.info(f"{len(fires)} incendies détectés dans la zone")
            return fires
            
        except requests.exceptions.RequestException as e:
            logger.error(f"Erreur lors de l'appel API NASA: {e}")
            return []
    
    def _format_bounds(self):
        """
        Formate les limites géographiques pour l'API NASA
        """
        return (f"{self.bounds['min_lon']},{self.bounds['min_lat']},"
                f"{self.bounds['max_lon']},{self.bounds['max_lat']}")
    
    def _process_fires_data(self, csv_text):
        """
        Traite les données CSV de NASA FIRMS
        
        Args:
            csv_text (str): Données brutes au format CSV
        
        Returns:
            list: Liste des incendies formatés
        """
        fires = []
        
        # Ignore l'en-tête
        lines = csv_text.strip().split('\n')[1:]
        
        for line in lines:
            if not line.strip():
                continue
            
            # Format CSV: latitude,longitude,acq_date,acq_time,frp,confidence,...
            parts = line.split(',')
            if len(parts) < 6:
                continue
            
            try:
                fire = {
                    'timestamp': datetime.now().isoformat(),
                    'detection_date': parts[2],  # Date de détection
                    'detection_time': parts[3],  # Heure de détection
                    'location': {
                        'lat': float(parts[0]),
                        'lon': float(parts[1])
                    },
                    'frp': float(parts[4]),  # Fire Radiative Power (puissance du feu)
                    'confidence': parts[5],  # Niveau de confiance
                    'source': 'NASA FIRMS',
                    'in_bassin_congo': self._is_in_bassin_congo(float(parts[0]), float(parts[1]))
                }
                
                # Ajoute des champs optionnels si disponibles
                if len(parts) > 6:
                    fire['satellite'] = parts[6]  # Satellite (MODIS, VIIRS, etc.)
                
                fires.append(fire)
                
            except (ValueError, IndexError) as e:
                logger.warning(f"Erreur lors du parsing d'une ligne: {e}")
                continue
        
        return fires
    
    def _is_in_bassin_congo(self, lat, lon):
        """
        Vérifie si un point est dans le Bassin du Congo
        
        Args:
            lat (float): Latitude
            lon (float): Longitude
        
        Returns:
            bool: True si dans la zone
        """
        return (self.bounds['min_lat'] <= lat <= self.bounds['max_lat'] and
                self.bounds['min_lon'] <= lon <= self.bounds['max_lon'])
    
    def send_to_kafka(self, fires):
        """
        Envoie chaque incendie à Kafka
        
        Args:
            fires (list): Liste des incendies
        """
        for fire in fires:
            try:
                # Clé basée sur la confiance pour le partitionnement
                key = f"fire_{fire['confidence']}"
                
                future = self.producer.send(
                    self.topic,
                    key=key,
                    value=fire
                )
                
                future.get(timeout=10)
                logger.debug(f"Incendie envoyé: {fire['location']}")
                
            except Exception as e:
                logger.error(f"Erreur lors de l'envoi à Kafka: {e}")
    
    def run(self, interval_hours=3):
        """
        Boucle principale de collecte des incendies
        
        Args:
            interval_hours (int): Intervalle entre chaque collecte (en heures)
        """
        logger.info(f"Démarrage de la collecte des incendies toutes les {interval_hours} heures")
        
        while True:
            try:
                logger.info("Collecte des données d'incendies...")
                fires = self.fetch_fires_data()
                
                if fires:
                    self.send_to_kafka(fires)
                    logger.info(f"{len(fires)} incendies envoyés à Kafka")
                else:
                    logger.info("Aucun incendie détecté")
                
                # Attend l'intervalle spécifié
                logger.info(f"Prochaine collecte dans {interval_hours} heures")
                time.sleep(interval_hours * 3600)
                
            except KeyboardInterrupt:
                logger.info("Arrêt demandé par l'utilisateur")
                break
            except Exception as e:
                logger.error(f"Erreur dans la boucle principale: {e}")
                time.sleep(300)  # Attend 5 minutes avant de réessayer
        
        self.producer.close()
        logger.info("Producteur fermé")

if __name__ == "__main__":
    producer = FiresDataProducer()
    
    # Test avec une collecte unique
    # fires = producer.fetch_fires_data()
    # print(json.dumps(fires[:2], indent=2))  # Affiche les 2 premiers
    # producer.send_to_kafka(fires)
    
    # Lancement continu
    producer.run(interval_hours=3)  # Collecte toutes les 3 heures
