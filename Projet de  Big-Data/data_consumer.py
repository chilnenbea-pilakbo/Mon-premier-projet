# data_consumer.py
"""
Consommateur Kafka pour stocker les données dans MongoDB
Lit les données des topics Kafka et les sauvegarde dans MongoDB
"""

import json
from kafka import KafkaConsumer
from pymongo import MongoClient, ASCENDING
from datetime import datetime
from config import Config
import logging
import threading

logging.basicConfig(level=logging.INFO, 
                   format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class DataConsumer:
    """
    Classe pour consommer les données Kafka et les stocker dans MongoDB
    """
    
    def __init__(self):
        """
        Initialisation du consommateur Kafka et de la connexion MongoDB
        """
        # Initialisation du consommateur Kafka
        self.consumer = KafkaConsumer(
            Config.KAFKA_TOPIC_WEATHER,
            Config.KAFKA_TOPIC_FIRES,
            bootstrap_servers=Config.KAFKA_BOOTSTRAP_SERVERS,
            value_deserializer=lambda v: json.loads(v.decode('utf-8')),
            key_deserializer=lambda v: v.decode('utf-8') if v else None,
            auto_offset_reset='earliest',  # Commence au début si pas d'offset
            enable_auto_commit=True,       # Commit automatique des offsets
            group_id='bassin_congo_group', # Groupe de consommateurs
            max_poll_records=100           # Nombre max de messages par poll
        )
        
        # Initialisation de MongoDB
        self.mongo_client = MongoClient(Config.MONGODB_URI)
        self.db = self.mongo_client[Config.MONGODB_DB]
        self.weather_collection = self.db[Config.MONGODB_COLLECTION_WEATHER]
        self.fires_collection = self.db[Config.MONGODB_COLLECTION_FIRES]
        
        # Création des index pour optimiser les requêtes
        self._create_indexes()
        
        logger.info("Consommateur initialisé avec succès")
    
    def _create_indexes(self):
        """
        Crée des index pour optimiser les recherches dans MongoDB
        """
        # Index pour la collection météo
        self.weather_collection.create_index([("timestamp", ASCENDING)])
        self.weather_collection.create_index([("location.city", ASCENDING)])
        self.weather_collection.create_index([
            ("location.city", ASCENDING),
            ("timestamp", ASCENDING)
        ])
        
        # Index pour la collection incendies
        self.fires_collection.create_index([("timestamp", ASCENDING)])
        self.fires_collection.create_index([("detection_date", ASCENDING)])
        self.fires_collection.create_index([("confidence", ASCENDING)])
        self.fires_collection.create_index([("location.lat", ASCENDING), ("location.lon", ASCENDING)])
        
        logger.info("Index MongoDB créés")
    
    def process_weather_message(self, message):
        """
        Traite et stocke un message météo
        
        Args:
            message: Message Kafka
        """
        try:
            data = message.value
            data['_id'] = f"{data['location']['city']}_{data['timestamp']}"
            data['kafka_info'] = {
                'topic': message.topic,
                'partition': message.partition,
                'offset': message.offset,
                'key': message.key
            }
            
            # Insertion dans MongoDB
            result = self.weather_collection.insert_one(data)
            logger.debug(f"Données météo stockées: {result.inserted_id}")
            
        except Exception as e:
            logger.error(f"Erreur lors du stockage météo: {e}")
    
    def process_fires_message(self, message):
        """
        Traite et stocke un message d'incendie
        
        Args:
            message: Message Kafka
        """
        try:
            data = message.value
            # Création d'un ID unique basé sur la localisation et la date
            data['_id'] = (f"{data['location']['lat']}_{data['location']['lon']}_"
                          f"{data['detection_date']}_{data['detection_time']}")
            data['kafka_info'] = {
                'topic': message.topic,
                'partition': message.partition,
                'offset': message.offset,
                'key': message.key
            }
            
            # Insertion dans MongoDB
            result = self.fires_collection.insert_one(data)
            logger.debug(f"Données incendie stockées: {result.inserted_id}")
            
        except Exception as e:
            logger.error(f"Erreur lors du stockage incendie: {e}")
    
    def run(self):
        """
        Boucle principale de consommation des messages
        """
        logger.info("Démarrage de la consommation des messages...")
        
        try:
            for message in self.consumer:
                # Traitement selon le topic
                if message.topic == Config.KAFKA_TOPIC_WEATHER:
                    self.process_weather_message(message)
                elif message.topic == Config.KAFKA_TOPIC_FIRES:
                    self.process_fires_message(message)
                
                # Log périodique (tous les 100 messages)
                if message.offset % 100 == 0:
                    logger.info(f"Progress: Topic {message.topic}, "
                              f"Partition {message.partition}, Offset {message.offset}")
                    
        except KeyboardInterrupt:
            logger.info("Arrêt demandé par l'utilisateur")
        finally:
            self.consumer.close()
            self.mongo_client.close()
            logger.info("Consommateur fermé")

class MultiTopicConsumer:
    """
    Gestionnaire pour consommer plusieurs topics en parallèle
    """
    
    def __init__(self):
        self.consumer = DataConsumer()
        self.threads = []
    
    def start(self):
        """
        Démarre la consommation dans un thread séparé
        """
        thread = threading.Thread(target=self.consumer.run)
        thread.daemon = True
        thread.start()
        self.threads.append(thread)
        logger.info("Consommateur démarré en arrière-plan")
    
    def stop(self):
        """
        Arrête la consommation
        """
        # La fermeture sera gérée par KeyboardInterrupt dans le thread
        pass

if __name__ == "__main__":
    # Test du consommateur
    consumer = DataConsumer()
    
    # Pour tester avec un nombre limité de messages
    # consumer.run(max_messages=10)
    
    # Pour une consommation continue
    consumer.run()
