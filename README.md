# 🚀 STREAMGUARD
## Pipeline Big Data de détection de fraudes en temps réel

**StreamGuard** est un projet de Data Engineering qui simule des transactions bancaires, traite les flux de données en continu et détecte les transactions suspectes.

### 🏗️ Architecture

**Python → Apache Kafka → Apache Spark → PostgreSQL → Power BI**

- **Python :** génération des transactions synthétiques.
- **Kafka :** transmission des événements en temps réel.
- **Spark Structured Streaming :** traitement et détection des fraudes.
- **PostgreSQL :** stockage des transactions et des détections.
- **Power BI :** visualisation et suivi des indicateurs.

### 📊 Dashboard Power BI

![Dashboard StreamGuard](docs/images/streamguard_dashboard.png)

### ⚙️ Technologies utilisées

`Python` · `Apache Kafka` · `Apache Spark` · `PostgreSQL` · `Docker` · `Power BI`

### 🔎 Détection des fraudes

Une transaction est considérée comme suspecte lorsque son montant est supérieur ou égal à **2 000 €**.

Les données sont entièrement synthétiques : aucune donnée bancaire réelle n'est utilisée.

### 📁 Structure du projet

```text
StreamGuard/
├── database/
│   └── schema.sql
├── docs/
│   └── images/
│       └── streamguard_dashboard.png
├── producer/
│   └── transaction_producer.py
├── spark/
│   └── jobs/
│       ├── fraud_detection.py
│       └── kafka_stream_test.py
├── docker-compose.yml
└── .gitignore
```

### ▶️ Installation et lancement

```bash
git clone https://github.com/russelpere8-crypto/StreamGuard.git
cd StreamGuard
docker compose up -d
```

Configurer ensuite les variables d'environnement dans `.env`, installer les dépendances Python et lancer le producteur ainsi que le traitement Spark.

### 🎯 Objectif

Mettre en œuvre une architecture Big Data complète, de la génération des événements jusqu'à leur exploitation analytique, en passant par le traitement de flux et la détection automatisée de transactions suspectes.

---

**STREAMGUARD — Du flux de données à la détection intelligente.**
