import json, time
from datetime import datetime, timezone
from urllib.request import Request, urlopen
from kafka import KafkaProducer

# Direccion de la API y nombre del topic que uso.
API = "https://api.citybik.es/gbfs/2/bicing/station_status.json"
TOPIC = "bicing_station_status"
# Configuro el productor para esperar confirmacion de Kafka.
producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    acks="all",
    retries=5,
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

# Consulto las estaciones y preparo un mensaje por cada una.
def capture():
    req = Request(API, headers={"User-Agent": "INACAP-BigData/1.0"})
    with urlopen(req, timeout=30) as response:
        stations = json.load(response).get("data", {}).get("stations", [])
    if not stations:
        raise RuntimeError("La API no devolvio estaciones")
    # Guardo la hora de esta consulta para ordenar observaciones despues.
    captured = int(datetime.now(timezone.utc).timestamp())
    # Guardo los envios para revisar sus confirmaciones.
    pending = []
    for s in stations:
        sid = s.get("station_id")
        if not sid:
            continue
        event = {
            "station_id": str(sid),
            "num_bikes_available": int(s.get("num_bikes_available", 0)),
            "num_docks_available": int(s.get("num_docks_available", 0)),
            "last_reported": int(s.get("last_reported", 0)),
            "captured_at": captured,
        }
        pending.append(producer.send(TOPIC, key=event["station_id"], value=event))
    # Espero a que Kafka termine de recibir los mensajes.
    producer.flush()
    sample = []
    # Compruebo la particion y el offset de algunos mensajes.
    for i, future in enumerate(pending):
        metadata = future.get(timeout=30)
        if i < 5:
            sample.append("partition=%d offset=%d" % (metadata.partition, metadata.offset))
    print("%s confirmados=%d; %s" % (
        datetime.now(timezone.utc).isoformat(), len(pending), " | ".join(sample)
    ), flush=True)

# Repito la captura cada minuto hasta detener el productor.
try:
    while True:
        try:
            capture()
        except Exception as exc:
            print("Error: %s" % exc, flush=True)
        time.sleep(60)
except KeyboardInterrupt:
    print("Productor detenido.", flush=True)
finally:
    producer.close()