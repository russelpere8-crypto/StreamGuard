
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

KAFKA_SERVEUR = "kafka:19092"
KAFKA_TOPIC = "transactions"

def main():
    spark = (
        SparkSession.builder
        .appName("Pipeline-Big-Data-Temps-Reel")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    print("Connexion au flux Kafka...")

    transactions = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_SERVEUR)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    resultat = transactions.select(
        col("key").cast("string").alias("cle"),
        col("value").cast("string").alias("transaction"),
        col("timestamp").alias("date_reception")
    )

    requete = (
        resultat.writeStream
        .format("console")
        .outputMode("append")
        .option("truncate", "false")
        .start()
    )

    print("Spark écoute maintenant les transactions Kafka...")
    requete.awaitTermination()


if __name__ == "__main__":
    main()
