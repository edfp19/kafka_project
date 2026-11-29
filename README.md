# Laboratorio de pases: Kafka a Spark

Pipeline mínimo de streaming que sigue cuatro pases en JSON del jugador `8` (minutos `4`, `9`, `15` y `22`) desde un productor en Python hasta Spark Structured Streaming, pasando por Apache Kafka en modo KRaft.

![Jugador 8: cuatro pases en la cancha (el del minuto 9 falla), registrados en Kafka en los offsets 0 a 3; Spark pasa de 2/3 (66.7 %) en el lote 0 a 3/4 (75.0 %) en el lote 1](docs/diagrama_pases.svg)

## Arquitectura

![Del productor a Spark: cómo viaja cada pase](docs/arquitectura.svg)

Los clientes de WSL entran por `127.0.0.1:9092`; Kafka guarda cada pase en un offset y leerlo no lo borra.

## Requisitos

- Docker y Docker Compose
- Python 3.12 con `uv`
- JDK 21 (para PySpark 4.2.1)

## Archivos

- `compose.yaml`: broker único `apache/kafka:4.4.0` publicado en `127.0.0.1:9092`.
- `producir_pases.py`: publica los tres primeros pases (`inicio`) o el cuarto (`cuarto`) con `enable.idempotence=True`.
- `leer_pases.py`: lector de control que relee la partición `0` desde el inicio sin commitear offsets.
- `procesar_pases.py`: consulta PySpark (`local[2]`, `startingOffsets="earliest"`, `dropDuplicates`, `groupBy("jugador")`, checkpoint en `./checkpoints/pases`).
- `test_calculo.py`: 5 pruebas unitarias de la agregación sin Kafka.
- `docs/diagrama_pases.svg`: lámina dibujada a mano en SVG: cancha reglamentaria con los cuatro pases, los registros del tópico `pases` (offsets `0` a `3`) y la precisión de Spark por microlote.
- `docs/arquitectura.svg`: diagrama de arquitectura del recorrido punta a punta.
- `evidencias/`: salidas capturadas del tópico, los mensajes y Spark.

## Ejecución

```bash
docker compose up -d
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --if-not-exists --topic pases \
  --partitions 1 --replication-factor 1

uv sync
uv run python test_calculo.py
uv run python producir_pases.py
uv run python leer_pases.py
uv run python procesar_pases.py
```

En una segunda terminal, con Spark activo:

```bash
uv run python producir_pases.py cuarto
```

## Resultado esperado

- `Batch: 0`: `3` intentos, `2` aciertos, `66.7 %` (`endOffset: 3`).
- `Batch: 1`: `4` intentos, `3` aciertos, `75.0 %` (`endOffset: 4`).
