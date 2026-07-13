# spark_analysis.py simplifié
"""
Analyse simplifiée sans connecteur Spark-MongoDB
"""

from pymongo import MongoClient
from datetime import datetime, timedelta
from config import Config
import logging
import time
import pandas as pd
import numpy as np

logging.basicConfig(level=logging.INFO, 
                   format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class EnvironmentalAnalyzer:
    """
    Classe pour l'analyse des données environnementales (sans Spark)
    """
    
    def __init__(self):
        """
        Initialisation de la connexion MongoDB
        """
        self.mongo_client = MongoClient(Config.MONGODB_URI)
        self.db = self.mongo_client[Config.MONGODB_DB]
        self.weather_collection = self.db[Config.MONGODB_COLLECTION_WEATHER]
        self.fires_collection = self.db[Config.MONGODB_COLLECTION_FIRES]
        self.analysis_collection = self.db[Config.MONGODB_COLLECTION_ANALYSIS]
        self.alerts_collection = self.db['alerts']
        
        logger.info("Analyseur initialisé avec MongoDB")
    
    
    def analyze_weather_trends(self):
        """
        Analyse les tendances météo à partir des données stockées
        """
        logger.info("Analyse des tendances météo...")
        
        # Récupération des données des dernières 24h
        start_date = datetime.now() - timedelta(days=1)
        weather_data = list(self.weather_collection.find({
            "timestamp": {"$gte": start_date.isoformat()}
        }))
        
        if not weather_data:
            logger.warning("Aucune donnée météo disponible")
            return
        
        # Conversion en DataFrame pandas
        df = pd.DataFrame(weather_data)
        
        # Extraction des infos de localisation
        df['city'] = df['location'].apply(lambda x: x['city'])
        df['date'] = pd.to_datetime(df['timestamp']).dt.date
        
        # Statistiques par ville
        daily_stats = []
        for city in df['city'].unique():
            city_data = df[df['city'] == city]
            stats = {
                'city': city,
                'date': str(datetime.now().date()),
                'avg_temperature': float(city_data['temperature'].mean()),
                'max_temperature': float(city_data['temperature'].max()),
                'min_temperature': float(city_data['temperature'].min()),
                'avg_humidity': float(city_data['humidity'].mean()),  # ← AJOUTÉ
                'min_humidity': float(city_data['humidity'].min()),    # ← AJOUTÉ
                'max_humidity': float(city_data['humidity'].max()),    # ← AJOUTÉ
                'measurement_count': len(city_data)
            }
            daily_stats.append(stats)
        
        # Sauvegarde des résultats
        analysis_result = {
            "timestamp": datetime.now().isoformat(),
            "analysis_type": "weather_trends",
            "daily_stats": daily_stats
        }
        
        self._save_analysis(analysis_result)
        logger.info(f"Analyse météo terminée - {len(daily_stats)} villes analysées")
        
        return daily_stats
    
    def detect_high_risk_areas(self):
        """
        Détecte les zones à haut risque d'incendie
        """
        logger.info("Détection des zones à haut risque...")
        
        # Récupération des dernières données météo (24h)
        weather_cutoff = datetime.now() - timedelta(hours=24)
        weather_data = list(self.weather_collection.find({
            "timestamp": {"$gte": weather_cutoff.isoformat()}
        }))
        
        # Récupération des incendies récents (7 jours)
        fires_cutoff = datetime.now() - timedelta(days=7)
        fires_data = list(self.fires_collection.find({
            "timestamp": {"$gte": fires_cutoff.isoformat()}
        }))
        
        if not weather_data or not fires_data:
            logger.warning("Données insuffisantes pour l'analyse de risque")
            return
        
        # Conversion en DataFrames
        weather_df = pd.DataFrame(weather_data)
        fires_df = pd.DataFrame(fires_data)
        
        # Extraction des coordonnées
        weather_df['lat'] = weather_df['location'].apply(lambda x: x['lat'])
        weather_df['lon'] = weather_df['location'].apply(lambda x: x['lon'])
        weather_df['city'] = weather_df['location'].apply(lambda x: x['city'])
        
        fires_df['lat'] = fires_df['location'].apply(lambda x: x['lat'])
        fires_df['lon'] = fires_df['location'].apply(lambda x: x['lon'])
        
        # Conditions de risque élevé
        high_risk_weather = weather_df[
            (weather_df['temperature'] > 30) & 
            (weather_df['humidity'] < 40)
        ]
        
        # Vérification de la proximité avec des incendies
        risk_areas = []
        for _, weather_row in high_risk_weather.iterrows():
            for _, fire_row in fires_df.iterrows():
                # Distance approximative (moins de 0.5 degrés ≈ 50km)
                if (abs(weather_row['lat'] - fire_row['lat']) < 0.5 and 
                    abs(weather_row['lon'] - fire_row['lon']) < 0.5):
                    risk_areas.append({
                        'city': weather_row['city'],
                        'lat': weather_row['lat'],
                        'lon': weather_row['lon'],
                        'temperature': weather_row['temperature'],
                        'humidity': weather_row['humidity']
                    })
                    break
        
        # Sauvegarde des résultats
        analysis_result = {
            "timestamp": datetime.now().isoformat(),
            "analysis_type": "high_risk_areas",
            "risk_areas": risk_areas,
            "risk_level": "HIGH" if risk_areas else "LOW"
        }
        
        self._save_analysis(analysis_result)
        
        # Génération d'alertes
        if risk_areas:
            self._generate_alerts(risk_areas)
        
        logger.info(f"Zones à haut risque détectées: {len(risk_areas)}")
        
        return risk_areas
    
    def _save_analysis(self, result):
        """
        Sauvegarde les résultats d'analyse dans MongoDB
        """
        try:
            self.analysis_collection.insert_one(result)
            logger.info(f"Résultats d'analyse sauvegardés: {result['analysis_type']}")
        except Exception as e:
            logger.error(f"Erreur lors de la sauvegarde: {e}")
    
    def _generate_alerts(self, risk_areas):
        """
        Génère des alertes pour les zones à risque
        """
        for area in risk_areas:
            alert = {
                "timestamp": datetime.now().isoformat(),
                "type": "HIGH_RISK_FIRE",
                "location": {
                    "city": area.get('city', 'Inconnu'),
                    "lat": area['lat'],
                    "lon": area['lon']
                },
                "conditions": {
                    "temperature": area['temperature'],
                    "humidity": area['humidity']
                },
                "message": f"Risque élevé d'incendie détecté dans la zone",
                "status": "active"
            }
            
            self.alerts_collection.insert_one(alert)
            logger.warning(f"ALERTE: {alert['message']}")
    
    def run_periodic_analysis(self, interval_minutes=30):
        """
        Lance les analyses périodiquement
        """
        logger.info(f"Démarrage des analyses périodiques (intervalle: {interval_minutes} minutes)")
        
        while True:
            try:
                logger.info("="*50)
                logger.info("Début du cycle d'analyse")
                
                self.analyze_weather_trends()
                self.detect_high_risk_areas()
                
                logger.info(f"Cycle terminé. Prochaine analyse dans {interval_minutes} minutes")
                logger.info("="*50)
                
                time.sleep(interval_minutes * 60)
                
            except KeyboardInterrupt:
                logger.info("Arrêt demandé par l'utilisateur")
                break
            except Exception as e:
                logger.error(f"Erreur: {e}")
                time.sleep(60)

if __name__ == "__main__":
    analyzer = EnvironmentalAnalyzer()
    analyzer.run_periodic_analysis(interval_minutes=30)
