"""Productor simple en Python para publicar pases en Kafka."""

import json
import sys
from confluent_kafka import Producer

BROKER = "localhost:9092"
TOPICO = "pases"

TANDAS = {
    "inicio": [
        {"jugador": 8, "minuto": 4, "completo": True},
        {"jugador": 8, "minuto": 9, "completo": False},
        {"jugador": 8, "minuto": 15, "completo": True},
    ],
    "cuarto": [
        {"jugador": 8, "minuto": 22, "completo": True},
    ],
}


def entregado(err, msg):
    """Muestra partición, offset, clave y JSON confirmados por el broker."""
    if err:
        raise RuntimeError(err)
    print(
        f"Partition:{msg.partition()}\tOffset:{msg.offset()}\t"
        f"Key:{msg.key().decode()}\t{msg.value().decode()}"
    )


tanda = sys.argv[1] if len(sys.argv) > 1 else "inicio"
productor = Producer({"bootstrap.servers": BROKER, "enable.idempotence": True})

for pase in TANDAS[tanda]:
    clave = f"{pase['jugador']}-{pase['minuto']}"
    valor = json.dumps(pase, separators=(",", ":"))
    productor.produce(TOPICO, key=clave, value=valor, callback=entregado)

restantes = productor.flush(10)
if restantes:
    raise RuntimeError(f"Quedaron {restantes} mensajes sin entregar")
