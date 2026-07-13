from kafka import KafkaProducer, KafkaConsumer
from kafka.errors import NoBrokersAvailable
import socket
import time

print("🔍 Test de connexion à Kafka...")

# Test 1 : Ping sur localhost:9092
sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
result = sock.connect_ex(('localhost', 9092))
if result == 0:
    print("✅ Port 9092 est ouvert et accessible")
else:
    print(f"❌ Port 9092 n'est pas accessible (code: {result})")
sock.close()

# Test 2 : Connexion avec KafkaProducer
try:
    producer = KafkaProducer(
        bootstrap_servers='localhost:9092',
        value_serializer=lambda v: str(v).encode('utf-8'),
        max_block_ms=5000
    )
    print("✅ Connexion KafkaProducer réussie !")
    producer.close()
except NoBrokersAvailable:
    print("❌ Aucun broker Kafka disponible")
except Exception as e:
    print(f"❌ Erreur inattendue: {e}")

# Test 3 : Liste les topics
try:
    consumer = KafkaConsumer(
        bootstrap_servers='localhost:9092',
        group_id='test-group',
        max_poll_records=1
    )
    topics = consumer.topics()
    print(f"✅ Topics disponibles: {topics}")
    consumer.close()
except Exception as e:
    print(f"❌ Impossible de lister les topics: {e}")
