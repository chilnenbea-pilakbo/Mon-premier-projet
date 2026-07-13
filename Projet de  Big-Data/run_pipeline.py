# run_pipeline.py
"""
Script d'orchestration pour lancer tous les composants du pipeline
"""

import subprocess
import time
import sys
import os
import signal
import threading
import logging

logging.basicConfig(level=logging.INFO, 
                   format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class PipelineOrchestrator:
    """
    Classe pour orchestrer l'exécution du pipeline complet
    """
    
    def __init__(self):
        self.processes = []
        self.running = True
        
        # Configuration des signaux pour un arrêt propre
        signal.signal(signal.SIGINT, self.signal_handler)
        signal.signal(signal.SIGTERM, self.signal_handler)
    
    def signal_handler(self, signum, frame):
        """
        Gestionnaire de signaux pour l'arrêt propre
        """
        logger.info("Signal d'arrêt reçu, arrêt des processus...")
        self.running = False
        self.stop_all()
        sys.exit(0)
    
    def start_docker_services(self):
        """
        Démarre les services Docker
        """
        logger.info("Démarrage des services Docker...")
        try:
            subprocess.run(["docker-compose", "up", "-d"], check=True)
            logger.info("Services Docker démarrés")
            time.sleep(10)  # Attente que Kafka soit prêt
        except subprocess.CalledProcessError as e:
            logger.error(f"Erreur lors du démarrage Docker: {e}")
            sys.exit(1)
    
    def start_kafka_producers(self):
        """
        Démarre les producteurs Kafka
        """
        logger.info("Démarrage des producteurs Kafka...")
        
        # Producteur météo
        weather_producer = subprocess.Popen(
            ["python", "weather_producer.py"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE
        )
        self.processes.append(weather_producer)
        
        # Producteur incendies
        fires_producer = subprocess.Popen(
            ["python", "fires_producer.py"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE
        )
        self.processes.append(fires_producer)
        
        logger.info("Producteurs démarrés")
    
    def start_kafka_consumer(self):
        """
        Démarre le consommateur Kafka
        """
        logger.info("Démarrage du consommateur Kafka...")
        consumer = subprocess.Popen(
            ["python", "data_consumer.py"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE
        )
        self.processes.append(consumer)
        logger.info("Consommateur démarré")
    
    def start_spark_analysis(self):
        """
        Démarre l'analyse Spark
        """
        logger.info("Démarrage de l'analyse Spark...")
        spark = subprocess.Popen(
            ["python", "spark_analysis.py"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE
        )
        self.processes.append(spark)
        logger.info("Analyse Spark démarrée")
    
    def start_dashboard(self):
        """
        Démarre le dashboard Streamlit
        """
        logger.info("Démarrage du dashboard Streamlit...")
        dashboard = subprocess.Popen(
            ["streamlit", "run", "dashboard.py"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE
        )
        self.processes.append(dashboard)
        logger.info("Dashboard démarré sur http://localhost:8501")
    
    def stop_all(self):
        """
        Arrête tous les processus
        """
        logger.info("Arrêt de tous les processus...")
        for process in self.processes:
            process.terminate()
        
        for process in self.processes:
            process.wait(timeout=5)
        
        logger.info("Arrêt des services Docker...")
        subprocess.run(["docker-compose", "down"], check=True)
        
        logger.info("Tous les services sont arrêtés")
    
    def run(self):
        """
        Lance tout le pipeline
        """
        logger.info("="*50)
        logger.info("Démarrage du pipeline de monitoring")
        logger.info("="*50)
        
        # Démarrage des services Docker
        self.start_docker_services()
        
        # Démarrage des composants
        self.start_kafka_producers()
        self.start_kafka_consumer()
        self.start_spark_analysis()
        self.start_dashboard()
        
        logger.info("\n" + "="*50)
        logger.info("Pipeline démarré avec succès!")
        logger.info("Dashboard disponible sur: http://localhost:8501")
        logger.info("Appuyez sur Ctrl+C pour arrêter tous les services")
        logger.info("="*50)
        
        # Boucle principale
        while self.running:
            try:
                time.sleep(1)
                
                # Vérification que les processus tournent toujours
                for i, process in enumerate(self.processes):
                    if process.poll() is not None:
                        logger.warning(f"Processus {i} arrêté avec code {process.returncode}")
                        
            except KeyboardInterrupt:
                break
        
        self.stop_all()

if __name__ == "__main__":
    orchestrator = PipelineOrchestrator()
    orchestrator.run()
