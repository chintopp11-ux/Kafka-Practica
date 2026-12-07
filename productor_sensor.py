from kafka import KafkaProducer
from datetime import datetime
import json
import random
import time

# Conexion con Kafka
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda dato: json.dumps(dato).encode('utf-8')
)

sensores = ['S-01', 'S-02', 'S-03', 'S-04']

print("PRODUCTOR DE SENSORES INICIADO")
print("Enviando datos cada segundo...")

try:
    while True:
        mensaje = {
            "sensor_id": random.choice(sensores),
            "temperatura": round(random.uniform(15, 38), 1),
            "timestamp": datetime.now().isoformat()
        }

        producer.send('telemetria-bruta', value=mensaje)
        producer.flush()

        print("Dato enviado:", mensaje)

        time.sleep(1)

except KeyboardInterrupt:
    print("\nProductor detenido.")

finally:
    producer.close()
