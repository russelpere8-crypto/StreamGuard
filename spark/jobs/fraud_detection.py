import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, when, lit, to_timestamp
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    BooleanType
)

KAFKA_SERVEUR = "kafka:19092"
KAFKA_TOPIC = "transactions"

POSTGRES_URL = (
    f"jdbc:postgresql://{os.getenv('POSTGRES_HOST', 'postgres')}:"
    f"{os.getenv('POSTGRES_PORT', '5432')}/"
    f"{os.getenv('POSTGRES_DB', 'transactions_db')}"
)

POSTGRES_PROPERTIES = {
    "user": os.getenv("POSTGRES_USER", "pipeline_user"),
    "password": os.environ["POSTGRES_PASSWORD"],
    "driver": "org.postgresql.Driver"
}

schema_transaction = StructType([
    StructField("transaction_id", StringType(), True),
    StructField("client_id", StringType(), True),
    StructField("montant", DoubleType(), True),
    StructField("ville", StringType(), True),
    StructField("pays", StringType(), True),
    StructField("date_transaction", StringType(), True),
    StructField("fraude", BooleanType(), True)
])



def enregistrer_dans_postgres(batch_df, batch_id):

    if batch_df.isEmpty():
        return

    # Éliminer les doublons à l'intérieur du lot
    batch_df = batch_df.dropDuplicates(["transaction_id"])

    # Préparer les transactions pour la table intermédiaire
    transactions_db = batch_df.select(
        lit(batch_id).cast("long").alias("batch_id"),
        col("transaction_id"),
        col("client_id"),
        col("montant"),
        col("ville"),
        col("pays"),
        to_timestamp(col("date_transaction")).alias("date_transaction"),
        col("fraude").alias("fraude_simulee")
    )

    # Préparer les détections pour la table intermédiaire
    detections_db = batch_df.select(
        lit(batch_id).cast("long").alias("batch_id"),
        col("transaction_id"),
        col("fraude_detectee"),
        col("motif_detection").alias("motif")
    )

    # Étape 1 : déposer les données dans les tables intermédiaires
    transactions_db.write \
        .format("jdbc") \
        .option("url", POSTGRES_URL) \
        .option("dbtable", "staging_transactions") \
        .options(**POSTGRES_PROPERTIES) \
        .mode("append") \
        .save()

    detections_db.write \
        .format("jdbc") \
        .option("url", POSTGRES_URL) \
        .option("dbtable", "staging_detections") \
        .options(**POSTGRES_PROPERTIES) \
        .mode("append") \
        .save()

    # Étape 2 : insertion sécurisée dans PostgreSQL
    jvm = batch_df.sparkSession._jvm

    # Charger le pilote avec le classloader de Spark
    loader = jvm.java.lang.Thread.currentThread().getContextClassLoader()
    driver_class = loader.loadClass("org.postgresql.Driver")
    driver = driver_class.newInstance()

    # Préparer les identifiants PostgreSQL
    proprietes = jvm.java.util.Properties()
    proprietes.setProperty("user", POSTGRES_PROPERTIES["user"])
    proprietes.setProperty("password", POSTGRES_PROPERTIES["password"])

    # Ouvrir directement la connexion avec le pilote
    connexion = driver.connect(POSTGRES_URL, proprietes)

    if connexion is None:
        raise Exception("Impossible d'ouvrir la connexion PostgreSQL.")

    try:
        connexion.setAutoCommit(False)
        statement = connexion.createStatement()

        # Insérer les transactions sans doublons
        statement.executeUpdate(f"""
            INSERT INTO transactions (
                transaction_id,
                client_id,
                montant,
                ville,
                pays,
                date_transaction,
                fraude_simulee
            )
            SELECT DISTINCT
                transaction_id,
                client_id,
                montant,
                ville,
                pays,
                date_transaction,
                fraude_simulee
            FROM staging_transactions
            WHERE batch_id = {int(batch_id)}
            ON CONFLICT (transaction_id) DO NOTHING
        """)

        # Insérer les détections sans doublons
        statement.executeUpdate(f"""
            INSERT INTO fraud_detections (
                transaction_id,
                fraude_detectee,
                motif
            )
            SELECT DISTINCT
                transaction_id,
                fraude_detectee,
                motif
            FROM staging_detections
            WHERE batch_id = {int(batch_id)}
            ON CONFLICT (transaction_id) DO NOTHING
        """)

        # Nettoyer les tables intermédiaires
        statement.executeUpdate(f"""
            DELETE FROM staging_transactions
            WHERE batch_id = {int(batch_id)}
        """)

        statement.executeUpdate(f"""
            DELETE FROM staging_detections
            WHERE batch_id = {int(batch_id)}
        """)

        connexion.commit()

        print(f"Lot {batch_id} enregistré sans doublons.")

    except Exception:
        connexion.rollback()
        raise

    finally:
        connexion.close()


def main():

    spark = (
        SparkSession.builder
        .appName("Detection-Fraude-Spark")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    print("Connexion au flux Kafka...")

    flux_kafka = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_SERVEUR)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    transactions = (
        flux_kafka
        .select(
            from_json(
                col("value").cast("string"),
                schema_transaction
            ).alias("donnees")
        )
        .select("donnees.*")
        .filter(col("transaction_id").isNotNull())
    )

    transactions_analysees = (
        transactions
        .withColumn(
            "fraude_detectee",
            when(col("montant") >= 2000, True).otherwise(False)
        )
        .withColumn(
            "motif_detection",
            when(
                col("montant") >= 2000,
                lit("Montant inhabituellement élevé")
            ).otherwise(lit("Aucune anomalie détectée"))
        )
    )

    requete = (
        transactions_analysees
        .writeStream
        .foreachBatch(enregistrer_dans_postgres)
        .outputMode("append")
        .option(
            "checkpointLocation",
            "/opt/spark/checkpoints/fraud-detection"
        )
        .start()
    )

    print("Spark analyse les transactions et les enregistre dans PostgreSQL...")

    requete.awaitTermination()


if __name__ == "__main__":
    main()