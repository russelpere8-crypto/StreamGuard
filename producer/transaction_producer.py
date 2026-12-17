import json
import random
import time
import uuid
from datetime import datetime, timezone

from faker import Faker
from kafka import KafkaProducer

fake = Faker("fr_FR")

KAFKA_SERVEUR = "localhost:9092"
TOPIC = "transactions"

def creer_transaction():
    montant = round(random.uniform(5, 3000), 2)

    # Simulation de transactions potentiellement frauduleuses
    fraude = montant >= 2000 or random.random() < 0.03

    return {
        "transaction_id": f"TX{uuid.uuid4().hex[:10].upper()}",
        "client_id": f"C{random.randint(1, 50):03d}",
        "montant": montant,
        "ville": fake.city(),
        "pays": "France",
        "date_transaction": datetime.now(timezone.utc).isoformat(),
        "fraude": fraude
    }


def main():
    print("Connexion à Kafka...")

    producer = KafkaProducer(
        bootstrap_servers=[KAFKA_SERVEUR],
        value_serializer=lambda data: json.dumps(
            data, ensure_ascii=False
        ).encode("utf-8"),
        acks="all",
        retries=5
    )

    print("Connecté à Kafka ! Génération des transactions...")
    print("Appuie sur CTRL+C pour arrêter.\n")

    try:
        while True:
            transaction = creer_transaction()

            future = producer.send(TOPIC, value=transaction)
            future.get(timeout=10)

            print(
                f"Transaction envoyée : "
                f"{transaction['transaction_id']} | "
                f"{transaction['montant']} € | "
                f"Fraude simulée : {transaction['fraude']}"
            )

            time.sleep(1)

    except KeyboardInterrupt:
        print("\nArrêt demandé.")

    finally:
        producer.flush()
        producer.close()
        print("Producteur Kafka arrêté proprement.")


if __name__ == "__main__":
    main()
