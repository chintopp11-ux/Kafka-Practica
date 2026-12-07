from kafka import KafkaConsumer
from pymongo import MongoClient
from datetime import datetime
import json

# Conexion con Kafka
consumer = KafkaConsumer(
    'telemetria-iot',
    bootstrap_servers=['localhost:9092'],
    group_id='grupo-iot',
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

# Conexion con MongoDB
mongo = MongoClient('mongodb://localhost:27017/')
db = mongo['examen_kafka']
coleccion = db['telemetria_enriquecida']

# Informacion de los sensores
sensores_info = {
    "S-01": {
        "ubicacion": "Invernadero Norte",
        "responsable": "Ana"
    },
    "S-02": {
        "ubicacion": "Invernadero Sur",
        "responsable": "Pedro"
    },
    "S-03": {
        "ubicacion": "Almacen Semillas",
        "responsable": "Laura"
    },
    "S-04": {
        "ubicacion": "Zona de Cuarentena",
        "responsable": "Marc"
    }
}

print("CONSUMIDOR IoT INICIADO")
print("Esperando mensajes de Kafka...")
print("Guardando datos enriquecidos en MongoDB...")

try:
    for mensaje in consumer:
        dato = mensaje.value

        info = sensores_info[dato["sensor_id"]]

        documento = {
            "sensor_id": dato["sensor_id"],
            "temperatura": dato["temperatura"],
            "ubicacion": info["ubicacion"],
            "responsable": info["responsable"],
            "timestamp": datetime.now().isoformat()
        }

        resultado = coleccion.insert_one(documento)

        print("Documento guardado:", documento)
        print("ID MongoDB:", resultado.inserted_id)
        print("--------------------------------")

except KeyboardInterrupt:
    print("\nConsumidor detenido.")

finally:
    consumer.close()
    mongo.close()
