from config import Config
from kafka import KafkaProducer
import json
import requests
from datetime import datetime

print("🔍 Test du producteur météo simplifié")
print("="*50)

# 1. Test connexion Kafka
print("\n1️⃣ Test de connexion à Kafka...")
try:
    producer = KafkaProducer(
        bootstrap_servers=Config.KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v, default=str).encode('utf-8')
    )
    print(f"   ✅ Connecté à Kafka sur {Config.KAFKA_BOOTSTRAP_SERVERS}")
except Exception as e:
    print(f"   ❌ Erreur connexion Kafka: {e}")
    exit(1)

# 2. Test API OpenWeather
print("\n2️⃣ Test de l'API OpenWeather...")
city = Config.CITIES[0]
url = "http://api.openweathermap.org/data/2.5/weather"
params = {
    'lat': city['lat'],
    'lon': city['lon'],
    'appid': Config.OPENWEATHER_API_KEY,
    'units': 'metric'
}

try:
    response = requests.get(url, params=params, timeout=10)
    print(f"   ✅ API répond (status: {response.status_code})")
    
    if response.status_code == 200:
        data = response.json()
        weather_data = {
            'timestamp': datetime.now().isoformat(),
            'location': {
                'lat': city['lat'], 
                'lon': city['lon'], 
                'city': city['name']
            },
            'temperature': data['main']['temp'],
            'humidity': data['main']['humidity'],
            'weather': data['weather'][0]['description']
        }
        print(f"   ✅ Données pour {city['name']}: {weather_data['temperature']}°C, {weather_data['humidity']}% humidité")
        
        # 3. Test envoi à Kafka
        print("\n3️⃣ Test d'envoi à Kafka...")
        future = producer.send(Config.KAFKA_TOPIC_WEATHER, value=weather_data)
        result = future.get(timeout=10)
        print(f"   ✅ Message envoyé à Kafka: topic={Config.KAFKA_TOPIC_WEATHER}, partition={result.partition}, offset={result.offset}")
    else:
        print(f"   ❌ Erreur API: {response.status_code}")
        print(f"   Réponse: {response.text[:200]}")
        
except requests.exceptions.RequestException as e:
    print(f"   ❌ Erreur de connexion à l'API: {e}")
except Exception as e:
    print(f"   ❌ Erreur inattendue: {e}")

finally:
    producer.close()
    print("\n✅ Test terminé")
