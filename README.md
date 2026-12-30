# 🛡️ StreamGuard
### Pipeline Big Data de détection de fraudes en temps réel

**StreamGuard** est un projet de Data Engineering qui met en œuvre une architecture de traitement de données en continu pour simuler, transporter, analyser et détecter des transactions bancaires suspectes.

Le projet reproduit le fonctionnement d'une chaîne de traitement événementielle : les transactions sont générées avec Python, transmises par Apache Kafka, traitées en temps réel avec Apache Spark Structured Streaming, puis enregistrées dans PostgreSQL pour leur exploitation analytique avec Power BI.

L'objectif est de démontrer la mise en œuvre d'une architecture Big Data complète, depuis la génération des événements jusqu'à leur visualisation.

---

## 📊 Résultats de la simulation

| Indicateur | Résultat |
|---|---:|
| Transactions générées | 94 |
| Fraudes simulées | 33 |
| Fraudes détectées | 32 |
| Seuil de détection | 2 000 € |
| Fréquence de génération | 1 transaction/seconde |

*Ces résultats correspondent à une exécution de démonstration et non à un benchmark de performance.*

---

## 🏗️ Architecture du projet

StreamGuard repose sur une architecture événementielle composée de cinq composants principaux.

```mermaid
flowchart TD
    A["Python + Faker<br/>Génération des transactions"]
    B["Apache Kafka 4.4.0<br/>Topic: transactions"]
    C["Apache Spark 4.3.0<br/>Structured Streaming"]
    D["Détection des fraudes<br/>Règle métier : montant ≥ 2 000 €"]
    E["PostgreSQL 17<br/>Transactions et détections"]
    F["Power BI<br/>Dashboard analytique"]

    A --> B
    B --> C
    C --> D
    D --> E
    E --> F
```

### Rôle des composants

| Technologie | Responsabilité |
|---|---|
| Python | Génération des transactions synthétiques |
| Faker | Création de données réalistes |
| Apache Kafka | Ingestion et transport des événements |
| Spark Structured Streaming | Lecture et traitement du flux |
| PostgreSQL | Persistance des transactions et détections |
| Docker Compose | Déploiement de l'infrastructure |
| Power BI | Analyse et visualisation des résultats |

---

## 1. Génération des transactions — Python & Faker

Le producteur Python simule une activité bancaire continue.

Chaque transaction est générée avec des caractéristiques permettant de représenter une opération financière.

### Structure d'une transaction

```json
{
  "transaction_id": "TXA12B34C56",
  "client_id": "C025",
  "montant": 2450.75,
  "ville": "Rouen",
  "pays": "France",
  "date_transaction": "2026-12-17T12:30:00+00:00",
  "fraude": true
}
```

Les champs comprennent :

- `transaction_id` : identifiant unique de la transaction.
- `client_id` : identifiant du client.
- `montant` : montant de l'opération.
- `ville` : ville associée à la transaction.
- `pays` : pays de l'opération.
- `date_transaction` : horodatage de la transaction.
- `fraude` : étiquette de fraude simulée servant de référence pour l'évaluation.

### Logique de génération

Le producteur utilise :

- Faker avec la localisation française (`fr_FR`).
- Des montants aléatoires compris entre 5 € et 3 000 €.
- 50 identifiants clients possibles.
- Des identifiants de transaction générés avec UUID.
- Une génération continue, à raison d'une transaction par seconde.

Une transaction est étiquetée comme frauduleuse lorsque son montant atteint 2 000 € ou lorsqu'une probabilité aléatoire de
