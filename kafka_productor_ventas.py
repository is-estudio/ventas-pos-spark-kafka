import time  # para pausar entre envíos
import json  # para serializar a JSON
import uuid  # para generar identificadores únicos de transacción
import random  # para simular datos aleatorios
from kafka import KafkaProducer  # cliente productor de Kafka

# --- Configuración básica ---
TOPIC = "transacciones_ventas"  # nombre del tópico destino
BOOTSTRAP_SERVERS = ["localhost:9092"]  # broker(s) Kafka; ajusta si no es local
EVENTS_PER_SECOND = 2  # cantidad aproximada de eventos por segundo

# --- Función que genera una transacción simulada ---
def generar_transaccion():
    # retorna un diccionario con los campos de una venta POS
    return {
        "tx_id": str(uuid.uuid4()),                      # id único de la transacción
        "store_id": random.randint(1, 5),                # tienda 1..5
        "product_id": random.randint(100, 120),          # producto 100..120
        "quantity": random.randint(1, 5),                # cantidad 1..5
        "price": round(random.uniform(3.0, 50.0), 2),    # precio entre 3.00 y 50.00
        "timestamp": int(time.time())                    # epoch seconds (evento)
    }

# --- Crear el productor Kafka ---
producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,                # dirección del broker
    value_serializer=lambda v: json.dumps(v).encode(),  # serializa dict -> JSON bytes
    acks="all",                                         # confirmación del broker (seguro)
    linger_ms=50                                        # micro-batching ligero
)

print(f"Enviando eventos a '{TOPIC}' (Ctrl+C para detener)...")

# --- Bucle principal de envío ---
try:
    # calcula el intervalo entre eventos según la tasa deseada
    intervalo = 1.0 / max(1, EVENTS_PER_SECOND)

    while True:
        evento = generar_transaccion()                         # crea una venta simulada
        future = producer.send(TOPIC, value=evento)            # envía al tópico
        metadata = future.get(timeout=10)                      # espera confirmación (bloqueante)
        print(f"Enviado {evento} → partition={metadata.partition}, offset={metadata.offset}")
        time.sleep(intervalo)                                  # pausa para controlar la tasa
except KeyboardInterrupt:
    # captura Ctrl+C para cerrar ordenadamente
    print("\nInterrumpido por el usuario.")
finally:
    producer.flush()  # asegura que todos los mensajes pendientes se envíen
    producer.close()  # cierra la conexión con Kafka
    print("Productor cerrado.")
