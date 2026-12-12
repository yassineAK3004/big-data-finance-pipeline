# 📈 Projet Big Data — Comparaison Oozie vs Airflow  
## Pipeline de Visualisation Financière

> **Module :** Big Data (BGD) | **Niveau :** 2ITE31  
> **Technologies :** Apache Airflow · Apache Oozie · Apache Hive · Apache Spark SQL · Streamlit · yfinance

---

## 🏗️ Architecture du Projet

```
┌─────────────────────────────────────────────────────────────────────┐
│                     PIPELINE BIG DATA FINANCIER                      │
│                                                                       │
│  ┌─────────┐    ┌─────────────┐    ┌────────┐    ┌────────────────┐ │
│  │ yfinance│───▶│   Airflow   │───▶│  Hive  │───▶│  Spark SQL     │ │
│  │  (API)  │    │  (DAG planif│    │(stockage│    │  (indicateurs) │ │
│  └─────────┘    └─────────────┘    └────────┘    └────────┬───────┘ │
│                                                             │         │
│                                                    ┌────────▼───────┐ │
│                                                    │   Streamlit    │ │
│                                                    │  (dashboard)   │ │
│                                                    └────────────────┘ │
└─────────────────────────────────────────────────────────────────────┘
```

---

## 📁 Structure des Fichiers

```
projet/
├── docker-compose.yml          # Stack complète (Airflow + Hive + Spark + Streamlit)
├── .env                        # Variables d'environnement
├── config/
│   └── hadoop.env              # Configuration Hadoop/HDFS
│
├── dags/
│   └── financial_pipeline_dag.py   # DAG Airflow (collecte → validation → Hive → Spark)
│
├── spark_jobs/
│   └── compute_indicators.py   # Job Spark SQL (MA, RSI, MACD, ADX, Bollinger, Stochastique)
│
├── hive_scripts/
│   └── create_tables.hql       # Schéma des tables Hive
│
├── oozie_workflow/
│   ├── workflow.xml            # Workflow Oozie équivalent
│   ├── coordinator.xml         # Planification Oozie
│   └── job.properties          # Propriétés du job Oozie
│
└── streamlit_app/
    ├── app.py                  # Dashboard (6 visualisations interactives)
    ├── Dockerfile              # Conteneur Streamlit
    └── requirements.txt        # Dépendances Python
```

---

## 🚀 Démarrage Rapide

### Prérequis
- Docker Desktop (≥ 24.0) + Docker Compose v2
- 8 Go RAM minimum recommandés
- Ports libres : 8080 (Airflow), 8081 (Spark UI), 8501 (Streamlit), 9870 (HDFS), 10000 (HiveServer2)

### Lancer la stack complète

```bash
# 1. Initialiser l'environnement
echo -e "AIRFLOW_UID=$(id -u)" >> .env

# 2. Démarrer tous les services
docker compose up -d

# 3. Attendre ~2 minutes, puis vérifier
docker compose ps
```

### Accès aux interfaces

| Service | URL | Credentials |
|---------|-----|-------------|
| **Airflow UI** | http://localhost:8080 | admin / admin |
| **Spark Master UI** | http://localhost:8081 | — |
| **HDFS NameNode** | http://localhost:9870 | — |
| **Streamlit Dashboard** | http://localhost:8501 | — |

### Mode démo sans Docker (Streamlit seul)

```bash
cd streamlit_app
pip install -r requirements.txt
streamlit run app.py
```
> En mode démo, les données sont collectées directement depuis Yahoo Finance sans Hive/Spark.

---

## 📊 Indicateurs Techniques Calculés

| Indicateur | Description | Paramètres |
|------------|-------------|------------|
| **MA** | Moyennes Mobiles Simples | 5, 10, 20, 50, 200 jours |
| **RSI** | Relative Strength Index | 14 périodes |
| **MACD** | Moving Average Convergence Divergence | 12, 26, 9 |
| **Bollinger Bands** | Bandes de Bollinger | 20 périodes, 2σ |
| **ADX** | Average Directional Index | 14 périodes |
| **ATR** | Average True Range | 14 périodes |
| **+DI / -DI** | Indicateurs Directionnels | 14 périodes |
| **Stochastique** | %K et %D | 14, 3 périodes |
| **Rendement journalier** | Variation % du cours | — |
| **Volume Relatif** | Volume / MA(20) Volume | — |

---

## 🔄 Comparaison Oozie vs Airflow

| Critère | Apache Oozie | Apache Airflow |
|---------|-------------|----------------|
| **Paradigme** | XML déclaratif | Python code-first |
| **Planification** | Coordinator XML (cron-like) | Paramètre `schedule_interval` |
| **Interface** | Web UI basique | UI riche + GraphView |
| **Dépendances** | Nœuds XML (`ok`/`error`) | Opérateur `>>` Python |
| **Monitoring** | Basique | Avancé (XCom, logs, alertes) |
| **Extensibilité** | Limité (action types fixes) | Très extensible (Operators custom) |
| **Intégration Hadoop** | Native (HDFS, MR, Hive, Pig) | Via Hooks/Operators |
| **Courbe d'apprentissage** | Modérée | Faible (Python) |
| **Communauté** | Mature, stabilisé | Très active |
| **Adapté pour** | Ecosystème Hadoop pur | Pipelines Python modernes |

### Conclusion
> **Airflow** est préférable pour ce projet car il offre une meilleure observabilité, un code plus maintenable (Python), et une intégration aisée avec des APIs modernes comme yfinance.  
> **Oozie** reste pertinent dans des environnements Hadoop pur déjà établis où les workflows MapReduce/Hive dominent.

---

## 🎯 Données Sources

| Source | Accès | Contenu |
|--------|-------|---------|
| **Yahoo Finance (yfinance)** | Bibliothèque Python | Cours OHLCV temps réel + historique |
| **Stooq** | API HTTP CSV | Données historiques alternatives |
| **Financial PhraseBank** | Dataset Hugging Face | Sentiment financier (dimension textuelle) |

---

## ✅ Conformité au Cahier des Charges

- [x] Présentation et comparaison Oozie vs Airflow (tableau + `oozie_workflow/`)
- [x] DAG Airflow planifié (Lundi–Vendredi 06h00) avec collecte yfinance → Hive
- [x] Spark SQL : MA, RSI, MACD, ADX, Bollinger, Stochastique, ATR, Stoch
- [x] Streamlit : **6 visualisations** avec filtres temporels (période, ticker, preset)
  - Chandeliers OHLC + Moyennes Mobiles + Bollinger
  - RSI + Stochastique  
  - MACD (ligne + signal + histogramme)
  - ADX + +DI/-DI
  - Distribution des rendements + Rendements cumulés
  - Heatmap de corrélation multi-actifs + Performance normalisée
- [x] Source principale : Yahoo Finance via yfinance
- [x] Toutes les technologies demandées : Oozie, Airflow, Hive, Spark SQL, Streamlit

