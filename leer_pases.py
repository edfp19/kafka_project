"""Lector simple que muestra partición, offset, clave y valor del tópico pases."""

from confluent_kafka import Consumer, OFFSET_BEGINNING, TopicPartition

BROKER = "localhost:9092"
TOPICO = "pases"

consumidor = Consumer({
    "bootstrap.servers": BROKER,
    "group.id": "lector-pases",
    "enable.auto.commit": False,
})

particion = TopicPartition(TOPICO, 0, OFFSET_BEGINNING)
inicio, proximo = consumidor.get_watermark_offsets(particion)
total = proximo - inicio
rango = f"offsets {inicio}..{proximo - 1}" if total else "sin mensajes"
print(f"Tópico {TOPICO}[0]: {total} mensajes ({rango})")

consumidor.assign([particion])
for _ in range(total):
    msg = consumidor.poll(5.0)
    if msg and not msg.error():
        clave = msg.key().decode() if msg.key() else "-"
        print(
            f"Partition:{msg.partition()}\tOffset:{msg.offset()}\t"
            f"Key:{clave}\t{msg.value().decode()}"
        )

consumidor.close()
