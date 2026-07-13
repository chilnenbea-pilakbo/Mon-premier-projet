# config.py
"""
Fichier de configuration pour les APIs
Inscris-toi sur ces sites pour obtenir des clés gratuites :
- OpenWeatherMap : https://openweathermap.org/api
- NASA FIRMS : https://firms.modaps.eosdis.nasa.gov/api/
"""

import os
from dotenv import load_dotenv

# Charge les variables d'environnement depuis .env
load_dotenv()

class Config:
    # Configuration OpenWeatherMap
    OPENWEATHER_API_KEY = os.getenv('OPENWEATHER_API_KEY', 'ta_clé_ici')
    
    # Configuration NASA FIRMS pour les incendies
    NASA_FIRMS_API_KEY = os.getenv('NASA_FIRMS_API_KEY', 'ta_clé_ici')
    
    # Configuration Kafka
    KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
    KAFKA_TOPIC_WEATHER = 'weather-data'
    KAFKA_TOPIC_FIRES = 'fires-data'
    
    # Configuration MongoDB
    MONGODB_URI = 'mongodb://localhost:27017/'
    MONGODB_DB = 'bassin_congo_db'
    MONGODB_COLLECTION_WEATHER = 'weather'
    MONGODB_COLLECTION_FIRES = 'fires'
    MONGODB_COLLECTION_ANALYSIS = 'analysis'
    
    # Coordonnées du Bassin du Congo (étendues)
    # Limites approximatives (latitude, longitude)
    BASSIN_CONGO_BOUNDS = {
        'min_lat': -13,   # Sud (inclut l'Angola et la Zambie)
        'max_lat': 9,      # Nord (inclut le Cameroun et la RCA)
        'min_lon': 6,      # Ouest (côte atlantique)
        'max_lon': 31      # Est (jusqu'au lac Tanganyika)
    }
    
    # Villes et zones forestières du Bassin du Congo
    CITIES = [
        # ============ CAMEROUN ============
        # Grandes villes
        {'name': 'Yaoundé', 'lat': 3.8667, 'lon': 11.5167},
        {'name': 'Douala', 'lat': 4.0511, 'lon': 9.7679},
        {'name': 'Garoua', 'lat': 9.3014, 'lon': 13.3977},
        {'name': 'Bamenda', 'lat': 5.9597, 'lon': 10.1458},
        {'name': 'Bertoua', 'lat': 4.5833, 'lon': 13.6833},
        {'name': 'Maroua', 'lat': 10.5919, 'lon': 14.3244},
        {'name': 'Ngaoundéré', 'lat': 7.3277, 'lon': 13.5847},
        {'name': 'Bafoussam', 'lat': 5.4777, 'lon': 10.4198},
        {'name': 'Kribi', 'lat': 2.9489, 'lon': 9.9096},  # Ville côtière
        {'name': 'Limbe', 'lat': 4.0238, 'lon': 9.2155},
        {'name': 'Ebolowa', 'lat': 2.9058, 'lon': 11.1497},
        
        # Zones forestières du Cameroun
        {'name': 'Réserve de Dja', 'lat': 3.0000, 'lon': 13.0000},  # Réserve de biosphère
        {'name': 'Parc National de Lobéké', 'lat': 2.2500, 'lon': 15.7500},  # Forêt du sud-est
        {'name': 'Parc National de Bouba Ndjida', 'lat': 8.6167, 'lon': 14.6667},
        {'name': 'Forêt de Bayang-Mbo', 'lat': 5.4167, 'lon': 9.6167},  # Sanctuaire de chimpanzés
        
        # ============ RÉPUBLIQUE DÉMOCRATIQUE DU CONGO ============
        # Grandes villes
        {'name': 'Kinshasa', 'lat': -4.3228, 'lon': 15.3222},
        {'name': 'Kisangani', 'lat': 0.5167, 'lon': 25.2000},
        {'name': 'Lubumbashi', 'lat': -11.6667, 'lon': 27.4667},
        {'name': 'Mbuji-Mayi', 'lat': -6.1500, 'lon': 23.6000},
        {'name': 'Kananga', 'lat': -5.9000, 'lon': 22.4167},
        {'name': 'Bukavu', 'lat': -2.5000, 'lon': 28.8667},
        {'name': 'Goma', 'lat': -1.6795, 'lon': 29.2265},
        {'name': 'Matadi', 'lat': -5.8167, 'lon': 13.4667},
        {'name': 'Mbandaka', 'lat': 0.0486, 'lon': 18.2603},
        {'name': 'Kikwit', 'lat': -5.0333, 'lon': 18.8333},
        
        # Zones forestières et parcs de RDC
        {'name': 'Parc National de Salonga', 'lat': -2.0000, 'lon': 22.0000},  # Plus grande forêt protégée
        {'name': 'Parc National des Virunga', 'lat': -0.4167, 'lon': 29.5000},  # Gorilles de montagne
        {'name': 'Parc National de Kahuzi-Biega', 'lat': -2.2500, 'lon': 28.7500},  # Gorilles des plaines
        {'name': 'Parc National de la Garamba', 'lat': 4.0000, 'lon': 29.5000},
        {'name': 'Forêt d\'Ituri', 'lat': 1.5000, 'lon': 28.5000},  # Forêt tropicale dense
        {'name': 'Forêt de Maiko', 'lat': -0.5000, 'lon': 27.0000},
        {'name': 'Réserve de Lomami', 'lat': -1.5000, 'lon': 24.5000},  # Habitat des bonobos
        {'name': 'Tourbières de l\'Équateur', 'lat': -1.0000, 'lon': 21.0000},  # Zones marécageuses
        
        # ============ RÉPUBLIQUE DU CONGO ============
        # Grandes villes
        {'name': 'Brazzaville', 'lat': -4.2667, 'lon': 15.2833},
        {'name': 'Pointe-Noire', 'lat': -4.7667, 'lon': 11.8667},
        {'name': 'Dolisie', 'lat': -4.2000, 'lon': 12.6667},
        {'name': 'Nkayi', 'lat': -4.1833, 'lon': 13.2833},
        {'name': 'Ouesso', 'lat': 1.6167, 'lon': 16.0500},
        
        # Zones forestières du Congo
        {'name': 'Parc National de Nouabalé-Ndoki', 'lat': 2.5000, 'lon': 16.5000},  # Forêt primaire
        {'name': 'Parc National d\'Odzala-Kokoua', 'lat': 1.5000, 'lon': 14.5000},  # Site UNESCO
        {'name': 'Parc National de Conkouati-Douli', 'lat': -3.9000, 'lon': 11.5000},  # Mangroves
        {'name': 'Forêt de la Lésio-Louna', 'lat': -3.0000, 'lon': 15.5000},  # Réserve de gorilles
        
        # ============ GABON ============
        # Grandes villes [citation:2][citation:6][citation:10]
        {'name': 'Libreville', 'lat': 0.3833, 'lon': 9.4500},
        {'name': 'Port-Gentil', 'lat': -0.7167, 'lon': 8.7833},
        {'name': 'Franceville', 'lat': -1.6333, 'lon': 13.5833},
        {'name': 'Oyem', 'lat': 1.6000, 'lon': 11.5833},
        {'name': 'Moanda', 'lat': -1.5667, 'lon': 13.2000},
        {'name': 'Lambaréné', 'lat': -0.7000, 'lon': 10.2167},
        {'name': 'Tchibanga', 'lat': -2.9333, 'lon': 11.0000},
        {'name': 'Koulamoutou', 'lat': -1.1333, 'lon': 12.4667},
        {'name': 'Makokou', 'lat': 0.5667, 'lon': 12.8667},
        
        # Zones forestières du Gabon
        {'name': 'Parc National de la Lopé', 'lat': -0.5000, 'lon': 11.5000},  # Site UNESCO
        {'name': 'Parc National de Loango', 'lat': -2.0000, 'lon': 9.5000},  # Savane, forêt, océan
        {'name': 'Parc National d\'Ivindo', 'lat': 0.0833, 'lon': 12.6667},  # Chutes de Kongou
        {'name': 'Parc National de Moukalaba-Doudou', 'lat': -2.5000, 'lon': 10.5000},
        {'name': 'Parc National des Plateaux Batéké', 'lat': -2.0000, 'lon': 14.0000},
        {'name': 'Parc National de Mayumba', 'lat': -3.5000, 'lon': 10.5000},  # Tortues marines
        {'name': 'Parc National de Waka', 'lat': -1.0000, 'lon': 11.0000},
        {'name': 'Forêt des Abeilles', 'lat': -0.5000, 'lon': 12.0000},  # Zone de recherche
        
        # ============ RÉPUBLIQUE CENTRAFRICAINE ============
        # Grandes villes
        {'name': 'Bangui', 'lat': 4.3667, 'lon': 18.5833},
        {'name': 'Bimbo', 'lat': 4.3333, 'lon': 18.5333},
        {'name': 'Berbérati', 'lat': 4.2667, 'lon': 15.7833},
        {'name': 'Bouar', 'lat': 5.9500, 'lon': 15.6000},
        {'name': 'Bambari', 'lat': 5.7667, 'lon': 20.6833},
        {'name': 'Bangassou', 'lat': 4.7333, 'lon': 22.8167},
        {'name': 'Mbaïki', 'lat': 3.8833, 'lon': 17.9833},
        
        # Zones forestières de RCA
        {'name': 'Parc National Dzanga-Ndoki', 'lat': 2.5000, 'lon': 16.5000},  # Forêt dense
        {'name': 'Réserve spéciale de Dzanga-Sangha', 'lat': 3.0000, 'lon': 16.0000},  # Éléphants de forêt
        {'name': 'Parc National de la Mbaéré Bodingué', 'lat': 4.0000, 'lon': 17.0000},
        {'name': 'Forêt de Ngotto', 'lat': 4.5000, 'lon': 18.0000},
        {'name': 'Massif forestier de l\'est', 'lat': 5.5000, 'lon': 24.5000},
        
        # ============ GUINÉE ÉQUATORIALE ============
        # Grandes villes
        {'name': 'Malabo', 'lat': 3.7500, 'lon': 8.7833},
        {'name': 'Bata', 'lat': 1.8667, 'lon': 9.7667},
        {'name': 'Ebebiyín', 'lat': 2.1500, 'lon': 11.3333},
        {'name': 'Evinayong', 'lat': 1.4500, 'lon': 10.5667},
        {'name': 'Mongomo', 'lat': 1.6333, 'lon': 11.3167},
        
        # Zones forestières de Guinée Équatoriale
        {'name': 'Parc National de Monte Alén', 'lat': 1.6667, 'lon': 10.3333},  # Forêt tropicale
        {'name': 'Réserve de Rio Campo', 'lat': 2.3333, 'lon': 10.0000},  # Mangroves côtières
        {'name': 'Parc National de l\'île de Bioko', 'lat': 3.5000, 'lon': 8.6667},
        
        # ============ ANGOLA (nord) ============
        # Le nord de l'Angola fait partie du bassin versant du Congo [citation:9]
        {'name': 'Cabinda', 'lat': -5.5500, 'lon': 12.2000},  # Enclave au nord
        {'name': 'Mbanza Congo', 'lat': -6.2667, 'lon': 14.2500},  # Ancienne capitale du Kongo
        {'name': 'Uíge', 'lat': -7.6167, 'lon': 15.0500},
        {'name': 'Forêt de Maiombe', 'lat': -4.5000, 'lon': 12.5000},  # Forêt transfrontalière
        
        # ============ RÉGIONS ADDITIONNELLES ============
        # Burundi (bassin du Congo - lac Tanganyika) [citation:9]
        {'name': 'Bujumbura', 'lat': -3.3822, 'lon': 29.3611},
        {'name': 'Réserve de la Rusizi', 'lat': -3.3000, 'lon': 29.2500},
        
        # Rwanda (bassin du Congo) [citation:9]
        {'name': 'Forêt de Nyungwe', 'lat': -2.5000, 'lon': 29.2000},  # Forêt de montagne
        
        # Tanzanie (bassin du Congo - lac Tanganyika) [citation:9]
        {'name': 'Kigoma', 'lat': -4.8833, 'lon': 29.6333},
        {'name': 'Parc National de Gombe', 'lat': -4.6667, 'lon': 29.6333},  # Recherche chimpanzés
        
        # Zambie (bassin du Congo - rivière Chambeshi) [citation:9]
        {'name': 'Source du Congo', 'lat': -11.8333, 'lon': 26.5000},  # Source du fleuve Congo
    ]
    
    # Note: Le Bassin du Congo couvre environ 3,7 millions de km²
    # et s'étend sur 9 pays (Cameroun, RCA, RDC, Congo, Guinée Équatoriale,
    # Gabon, Angola, Rwanda, Burundi, Tanzanie, Zambie) [citation:1][citation:4][citation:5]
