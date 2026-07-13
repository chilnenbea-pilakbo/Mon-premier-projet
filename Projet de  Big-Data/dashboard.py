# dashboard.py
"""
Dashboard Streamlit pour visualiser les données environnementales
du Bassin du Congo
"""

import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from pymongo import MongoClient
from datetime import datetime, timedelta
import folium
from streamlit_folium import folium_static
import json
from config import Config

# Configuration de la page
st.set_page_config(
    page_title="Monitoring Bassin du Congo",
    page_icon="🌍",
    layout="wide"
)

class Dashboard:
    """
    Classe principale du dashboard
    """
    
    def __init__(self):
        """
        Initialisation de la connexion MongoDB
        """
        self.client = MongoClient(Config.MONGODB_URI)
        self.db = self.client[Config.MONGODB_DB]
        self.weather_collection = self.db[Config.MONGODB_COLLECTION_WEATHER]
        self.fires_collection = self.db[Config.MONGODB_COLLECTION_FIRES]
        self.analysis_collection = self.db[Config.MONGODB_COLLECTION_ANALYSIS]
        self.alerts_collection = self.db['alerts']
        
        # Style personnalisé
        st.markdown("""
        <style>
        .main-header {
            text-align: center;
            padding: 1rem;
            background: linear-gradient(90deg, #006400 0%, #228B22 100%);
            color: white;
            border-radius: 10px;
            margin-bottom: 2rem;
        }
        .metric-card {
            background: linear-gradient(135deg, #f5f7fa 0%, #c3cfe2 100%);
            padding: 1rem;
            border-radius: 10px;
            box-shadow: 0 2px 5px rgba(0,0,0,0.1);
        }
        .alert-box {
            padding: 1rem;
            border-radius: 5px;
            margin: 0.5rem 0;
        }
        </style>
        """, unsafe_allow_html=True)
    
    def run(self):
        """
        Méthode principale pour lancer le dashboard
        """
        # En-tête
        st.markdown("""
        <div class="main-header">
            <h1>Monitoring Environnemental du Bassin du Congo</h1>
            <p>Surveillance en temps réel des écosystèmes et détection des risques</p>
        </div>
        """, unsafe_allow_html=True)
        
        # Sidebar pour la navigation
        st.sidebar.title("Navigation")
        page = st.sidebar.radio(
            "Aller à :",
            ["Vue d'ensemble", "Données météo", "Incendies", "Analyses", "Alertes"]
        )
        
        # Filtres temporels dans la sidebar
        st.sidebar.header("Filtres")
        days_back = st.sidebar.slider(
            "Période (jours)",
            min_value=1,
            max_value=30,
            value=7
        )
        
        # Affichage de la page sélectionnée
        if page == "Vue d'ensemble":
            self.show_overview(days_back)
        elif page == "Données météo":
            self.show_weather(days_back)
        elif page == "Incendies":
            self.show_fires(days_back)
        elif page == "Analyses":
            self.show_analysis()
        elif page == "Alertes":
            self.show_alerts()
    
    def show_overview(self, days_back):
        """
        Vue d'ensemble du système
        """
        st.header("Vue d'ensemble")
        
        # Calcul des métriques
        start_date = datetime.now() - timedelta(days=days_back)
        
        # Compteurs
        weather_count = self.weather_collection.count_documents({
            "timestamp": {"$gte": start_date.isoformat()}
        })
        
        fires_count = self.fires_collection.count_documents({
            "timestamp": {"$gte": start_date.isoformat()}
        })
        
        alerts_active = self.alerts_collection.count_documents({
            "status": "active"
        })
        
        # Affichage des métriques
        col1, col2, col3, col4 = st.columns(4)
        
        with col1:
            st.markdown("""
            <div class="metric-card">
                <h3> Stations météo</h3>
                <h2>{}</h2>
                <p>Villes surveillées</p>
            </div>
            """.format(len(Config.CITIES)), unsafe_allow_html=True)
        
        with col2:
            st.markdown("""
            <div class="metric-card">
                <h3> Mesures</h3>
                <h2>{}</h2>
                <p>Derniers {} jours</p>
            </div>
            """.format(weather_count, days_back), unsafe_allow_html=True)
        
        with col3:
            st.markdown("""
            <div class="metric-card">
                <h3> Incendies</h3>
                <h2>{}</h2>
                <p>Détectés</p>
            </div>
            """.format(fires_count), unsafe_allow_html=True)
        
        with col4:
            color = "red" if alerts_active > 0 else "green"
            st.markdown("""
            <div class="metric-card" style="border-left: 5px solid {};">
                <h3> Alertes</h3>
                <h2>{}</h2>
                <p>Actives</p>
            </div>
            """.format(color, alerts_active), unsafe_allow_html=True)
        
        # Carte de la région
        st.subheader(" Carte de la région")
        self.show_map(days_back)
        
        # Dernières alertes
        st.subheader(" Dernières alertes")
        self.show_recent_alerts()
    
    def show_map(self, days_back):
        """
        Affiche une carte avec les incendies récents
        """
        # Création de la carte centrée sur le Cameroun
        m = folium.Map(location=[4.5, 12.5],
        zoom_start=6,
        width='100%',      # Largeur 100% du conteneur
        height=600         # Hauteur en pixels (augmentée)
        )
        
        # Ajout des villes
        for city in Config.CITIES:
            folium.Marker(
                [city['lat'], city['lon']],
                popup=city['name'],
                icon=folium.Icon(color='blue', icon='info-sign')
            ).add_to(m)
        
        # Ajout des incendies récents
        start_date = datetime.now() - timedelta(days=days_back)
        fires = self.fires_collection.find({
            "timestamp": {"$gte": start_date.isoformat()}
        }).limit(100)
        
        for fire in fires:
            color = 'red' if fire['confidence'] == 'high' else 'orange' if fire['confidence'] == 'medium' else 'yellow'
            folium.CircleMarker(
                [fire['location']['lat'], fire['location']['lon']],
                radius=5,
                popup=f"FRP: {fire['frp']}<br>Confiance: {fire['confidence']}",
                color=color,
                fill=True
            ).add_to(m)
        
        # Affichage de la carte
        folium_static(m,width=1000, height=600)  # Largeur 1000px, hauteur 600px )
    
    def show_weather(self, days_back):
        """
        Page des données météo
        """
        st.header("🌡️ Données météo")
        
        # Sélection de la ville
        selected_city = st.selectbox(
            "Sélectionner une ville",
            [city['name'] for city in Config.CITIES]
        )
        
        # Récupération des données
        start_date = datetime.now() - timedelta(days=days_back)
        weather_data = list(self.weather_collection.find({
            "location.city": selected_city,
            "timestamp": {"$gte": start_date.isoformat()}
        }).sort("timestamp", -1))
        
        if weather_data:
            # Conversion en DataFrame
            df = pd.DataFrame(weather_data)
            df['datetime'] = pd.to_datetime(df['timestamp'])
            df = df.sort_values('datetime')
            
            # Graphiques
            col1, col2 = st.columns(2)
            
            with col1:
                # Température
                fig_temp = px.line(
                    df, x='datetime', y='temperature',
                    title=f"Température - {selected_city}",
                    labels={'temperature': 'Température (°C)', 'datetime': 'Date'}
                )
                st.plotly_chart(fig_temp, use_container_width=True)
            
            with col2:
                # Humidité
                fig_humidity = px.line(
                    df, x='datetime', y='humidity',
                    title=f"Humidité - {selected_city}",
                    labels={'humidity': 'Humidité (%)', 'datetime': 'Date'}
                )
                st.plotly_chart(fig_humidity, use_container_width=True)
            
            # Dernières mesures
            st.subheader(" Dernières mesures")
            st.dataframe(
                df[['datetime', 'temperature', 'humidity', 'pressure', 'wind_speed', 'weather_description']]
                .tail(10)
                .sort_values('datetime', ascending=False)
            )
        else:
            st.info(f"Aucune donnée météo disponible pour {selected_city}")
    
    def show_fires(self, days_back):
        """
        Page des données d'incendies
        """
        st.header(" Surveillance des incendies")
        
        # Récupération des données
        start_date = datetime.now() - timedelta(days=days_back)
        fires_data = list(self.fires_collection.find({
            "timestamp": {"$gte": start_date.isoformat()}
        }).sort("timestamp", -1))
        
        if fires_data:
            # Statistiques
            df = pd.DataFrame(fires_data)
            
            col1, col2, col3 = st.columns(3)
            
            with col1:
                st.metric("Total incendies", len(fires_data))
            
            with col2:
                high_conf = len([f for f in fires_data if f['confidence'] == 'high'])
                st.metric("Confiance élevée", high_conf)
            
            with col3:
                avg_frp = df['frp'].mean()
                st.metric("FRP moyen", f"{avg_frp:.2f} MW")
            
            # Carte des incendies
            st.subheader(" Localisation des incendies")
            
            # Création de la carte
            m = folium.Map(location=[4.5, 12.5], zoom_start=6)
            
            for fire in fires_data:
                color = 'red' if fire['confidence'] == 'high' else 'orange'
                folium.CircleMarker(
                    [fire['location']['lat'], fire['location']['lon']],
                    radius=fire['frp'] / 10,  # Taille proportionnelle à la puissance
                    popup=f"Date: {fire['detection_date']}<br>FRP: {fire['frp']}<br>Confiance: {fire['confidence']}",
                    color=color,
                    fill=True
                ).add_to(m)
            
            folium_static(m)
            
            # Distribution par confiance
            st.subheader("Distribution par niveau de confiance")
            conf_df = df['confidence'].value_counts().reset_index()
            conf_df.columns = ['Confiance', 'Nombre']
            
            fig_conf = px.pie(conf_df, values='Nombre', names='Confiance')
            st.plotly_chart(fig_conf, use_container_width=True)
            
        else:
            st.info("Aucun incendie détecté sur la période")
    
    def show_analysis(self):
        """
        Page des analyses
        """
        st.header("Analyses et tendances")
        
        # Récupération des dernières analyses
        analyses = list(self.analysis_collection.find().sort("timestamp", -1).limit(5))
        
        if not analyses:
            st.info("Aucune analyse disponible")
            return
        
        # Pour chaque analyse
        for analysis in analyses:
            with st.expander(f"📈 Analyse du {analysis['timestamp'][:19]} - {analysis['analysis_type']}"):
                
                # Affichage selon le type d'analyse
                if analysis['analysis_type'] == 'weather_trends':
                    self._display_weather_trends(analysis)
                elif analysis['analysis_type'] == 'high_risk_areas':
                    self._display_risk_areas(analysis)
                else:
                    st.json(analysis)
        
    def _display_weather_trends(self, analysis):
        """
        Affiche les tendances météo sous forme de graphiques
        """
        st.subheader("🌡️ Tendances météo par ville")
        
        if 'daily_stats' not in analysis:
            st.warning("Données incomplètes")
            return
        
        # Création d'un DataFrame à partir des stats
        stats_data = []
        for stat in analysis['daily_stats']:
            stats_data.append({
                'Ville': stat['city'],
                'Température moyenne (°C)': stat['avg_temperature'],
                'Température max (°C)': stat['max_temperature'],
                'Température min (°C)': stat['min_temperature'],
                'Humidité moyenne (%)': stat['avg_humidity'],
                'Nombre de mesures': stat['measurement_count']
            })
        
        df_stats = pd.DataFrame(stats_data)
        # Graphique en barres des températures
        col1, col2 = st.columns(2)
        
        with col1:
            fig_temp = px.bar(
                df_stats, 
                x='Ville', 
                y=['Température moyenne (°C)', 'Température max (°C)', 'Température min (°C)'],
                title="Températures par ville",
                barmode='group'
            )
            st.plotly_chart(fig_temp, use_container_width=True)
        
        with col2:
            fig_hum = px.bar(
                df_stats,
                x='Ville',
                y='Humidité moyenne (%)',
                title="Humidité moyenne par ville",
                color='Humidité moyenne (%)',
                color_continuous_scale='Blues'
            )
            st.plotly_chart(fig_hum, use_container_width=True)
            # Tableau des données
            st.subheader("📋 Détail des mesures")
            st.dataframe(df_stats, use_container_width=True)

        
        
    def _display_risk_areas(self, analysis):
        """
        Affiche les zones à risque
        """
        st.subheader("⚠️ Zones à risque détectées")
        
        risk_level = analysis.get('risk_level', 'LOW')
        if risk_level == 'HIGH':
            st.error(f"🚨 NIVEAU DE RISQUE ÉLEVÉ")
        else:
            st.success(f"✅ Niveau de risque : FAIBLE")
        
        risk_areas = analysis.get('risk_areas', [])
        if risk_areas:
            df_risks = pd.DataFrame(risk_areas)
            st.dataframe(df_risks)
            
            # Carte des zones à risque
            if not df_risks.empty and 'lat' in df_risks.columns and 'lon' in df_risks.columns:
                st.subheader("🗺️ Localisation des zones à risque")
                m = folium.Map(location=[4.5, 12.5], zoom_start=6)
                for _, area in df_risks.iterrows():
                    folium.Marker(
                        [area['lat'], area['lon']],
                        popup=f"{area.get('city', 'Inconnu')}: {area['temperature']}°C, {area['humidity']}%",
                        icon=folium.Icon(color='red', icon='warning-sign')
                    ).add_to(m)
                folium_static(m, width=800, height=400)
        else:
            st.info("Aucune zone à risque détectée")
    
    def show_alerts(self):
        """
        Page des alertes
        """
        st.header(" Gestion des alertes")
        
        # Filtres
        status_filter = st.selectbox(
            "Statut",
            ["Toutes", "actives", "résolues"]
        )
        
        # Récupération des alertes
        query = {}
        if status_filter != "Toutes":
            query["status"] = status_filter
        
        alerts = list(self.alerts_collection.find(query).sort("timestamp", -1))
        
        if alerts:
            for alert in alerts:
                color = "🔴" if alert['status'] == 'active' else "🟢"
                
                col1, col2, col3 = st.columns([3, 1, 1])
                
                with col1:
                    st.markdown(f"""
                    <div class="alert-box" style="background-color: {'#ffeeee' if alert['status'] == 'active' else '#eeffee'}">
                        <h4>{color} {alert['type']}</h4>
                        <p><strong>Lieu:</strong> {alert['location'].get('city', 'Inconnu')}</p>
                        <p><strong>Message:</strong> {alert['message']}</p>
                        <p><strong>Date:</strong> {alert['timestamp']}</p>
                    </div>
                    """, unsafe_allow_html=True)
                
                with col2:
                    if alert['status'] == 'active':
                        if st.button("✓ Résoudre", key=alert['_id']):
                            self.alerts_collection.update_one(
                                {"_id": alert['_id']},
                                {"$set": {"status": "resolved"}}
                            )
                            st.rerun()
        else:
            st.info("Aucune alerte")
    
    def show_recent_alerts(self):
        """
        Affiche les alertes récentes dans la vue d'ensemble
        """
        recent_alerts = list(self.alerts_collection.find(
            {"status": "active"}
        ).sort("timestamp", -1).limit(5))
        
        if recent_alerts:
            for alert in recent_alerts:
                st.warning(f"**{alert['location'].get('city', 'Inconnu')}**: {alert['message']}")
        else:
            st.success("Aucune alerte active")

if __name__ == "__main__":
    dashboard = Dashboard()
    dashboard.run()
