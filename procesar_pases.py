"""Consulta de Spark Structured Streaming que agrega la precisión de pase por jugador."""

import time
from pyspark.sql import SparkSession, functions as F

ESQUEMA = "jugador INT, minuto INT, completo BOOLEAN"


def calcular_resumen(pases):
    """Deduplica por (jugador, minuto) y calcula intentos, aciertos y precisión."""
    return (
        pases.dropDuplicates(["jugador", "minuto"])
        .groupBy("jugador")
        .agg(
            F.max("minuto").alias("ultimo_minuto"),
            F.count("*").alias("intentados"),
            F.sum(F.col("completo").cast("int")).alias("acertados"),
        )
        .withColumn("precision_pct", F.round(100 * F.col("acertados") / F.col("intentados"), 1))
    )


if __name__ == "__main__":
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("Pases del jugador")
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # Suscripción al tópico de Kafka desde el inicio del historial cuando no existe checkpoint.
    mensajes = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "localhost:9092")
        .option("subscribe", "pases")
        .option("startingOffsets", "earliest")
        .load()
    )

    # Parseo del payload JSON con esquema tipado y descarte de registros incompletos.
    pases = (
        mensajes.select(F.from_json(F.col("value").cast("string"), ESQUEMA).alias("p"))
        .select("p.*")
        .dropna(subset=["jugador", "minuto", "completo"])
    )

    # Salida completa en consola con checkpoint para persistir offsets y estado acumulado.
    consulta = (
        calcular_resumen(pases)
        .writeStream.format("console")
        .outputMode("complete")
        .option("checkpointLocation", "./checkpoints/pases")
        .start()
    )

    # Impresión única por microlote con datos: filas leídas y offsets de inicio/fin en Kafka.
    vistos = set()
    try:
        while consulta.isActive:
            for p in consulta.recentProgress:
                bid = p["batchId"]
                if p["numInputRows"] > 0 and bid not in vistos:
                    vistos.add(bid)
                    src = p["sources"][0]
                    print(
                        f"[PROGRESO] batchId={bid} numInputRows={p['numInputRows']} "
                        f"startOffset={src['startOffset']} endOffset={src['endOffset']}",
                        flush=True,
                    )
            time.sleep(0.5)
    except KeyboardInterrupt:
        consulta.stop()
