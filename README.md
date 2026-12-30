# 🛡️ StreamGuard — Real-Time Fraud Detection Pipeline

**StreamGuard** est un projet Big Data de détection de transactions suspectes en temps réel. Il repose sur une architecture de streaming combinant Python, Apache Kafka, Apache Spark Structured Streaming et PostgreSQL, avec Power BI pour l'analyse des résultats.

## 📊 DashBoard Résultats de la simulation


<img width="3840" height="1920" alt="StreamGuard" src="https://github.com/user-attachments/assets/28213612-ea23-4c82-9ff3-079d2913dece" />


| Indicateur | Résultat |
|---|---:|
| Transactions générées | 94 |
| Fraudes simulées | 33 |
| Fraudes détectées | 32 |
| Seuil de détection | 2 000 € |

## 🏗️ Architecture

```mermaid
flowchart TD
    A["Python + Faker<br/>Génération"]
    B["Apache Kafka<br/>Ingestion"]
    C["Spark Structured Streaming<br/>Traitement"]
    D["Détection par règles métier"]
    E["PostgreSQL<br/>Stockage"]
    F["Power BI<br/>Visualisation"]

    A --> B --> C --> D --> E --> F
```

## ⚙️ Fonctionnement

**1. Génération des données**

Python et Faker génèrent des transactions synthétiques comprenant un identifiant, un client, un montant, une localisation et une date.

**2. Ingestion avec Kafka**

Les transactions sont publiées dans le topic `transactions`, qui assure le transport des événements entre le producteur et le moteur de traitement.

**3. Traitement avec Spark**

Spark Structured Streaming :
- Consomme les événements Kafka.
- Désérialise les messages JSON.
- Élimine les transactions invalides et les doublons dans les micro-lots.
- Applique une règle métier : montant supérieur ou égal à 2 000 €.
- Transmet les résultats vers PostgreSQL avec `foreachBatch`.

**4. Stockage PostgreSQL**

Les transactions et les résultats de détection sont conservés dans deux tables principales, avec des tables intermédiaires pour la préparation des lots.

**5. Visualisation Power BI**

Les données stockées permettent d'analyser les volumes transactionnels, les montants et les résultats de détection.

## 🧠 Logique de détection

```python
when(col("montant") >= 2000, True).otherwise(False)
```

Une transaction est considérée comme suspecte lorsque son montant atteint ou dépasse 2 000 €.

Le générateur utilise une logique distincte pour attribuer l'étiquette `fraude` : montant élevé ou probabilité aléatoire de 3 %.

Cette distinction explique l'écart entre les fraudes simulées et les fraudes détectées.

## 🛠️ Stack technique

| Domaine | Technologies |
|---|---|
| Langage | Python |
| Génération | Faker |
| Message Broker | Apache Kafka 4.4.0 |
| Stream Processing | Apache Spark 4.3.0 |
| Base de données | PostgreSQL 17 |
| Infrastructure | Docker Compose |
| Visualisation | Power BI |

## 🚀 Installation

**Prérequis :** Python, Docker Desktop et Docker Compose.

```bash
git clone https://github.com/russelpere8-crypto/StreamGuard.git
cd StreamGuard
```

Configurer les variables d'environnement :

```powershell
Copy-Item .env.example .env
```

Démarrer les services :

```bash
docker compose up -d
```

Installer les dépendances :

```bash
pip install -r requirements.txt
```

Démarrer le traitement Spark, puis le producteur Python :

```bash
python producer/transaction_producer.py
```

*Le traitement Spark doit être lancé avant le producteur. Les connecteurs Kafka et PostgreSQL doivent être disponibles dans l'environnement Spark.*

## 📁 Structure du projet

```text
StreamGuard/
├── database/
│   └── schema.sql
├── docs/
│   └── images/
├── producer/
│   └── transaction_producer.py
├── spark/
│   └── jobs/
│       ├── fraud_detection.py
│       └── kafka_stream_test.py
├── .env.example
├── docker-compose.yml
├── requirements.txt
└── README.md
```

## ⚠️ Limites et perspectives

StreamGuard est un projet expérimental utilisant des transactions synthétiques et une détection fondée sur des règles métier.

Perspectives d'évolution :
- Détection comportementale par client.
- Analyse par fenêtres temporelles.
- Intégration de modèles de Machine Learning.
- Monitoring du débit et de la latence.
- Tests de charge à grande échelle.

## 🎯 Compétences développées

Architecture événementielle · Data Streaming · Apache Kafka · Spark Structured Streaming · Python · PostgreSQL · Docker · Business Intelligence.

---

**StreamGuard — Du flux de données à la détection de fraudes.** 🛡️


