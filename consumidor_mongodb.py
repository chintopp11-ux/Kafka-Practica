from kafka import KafkaConsumer, TopicPartition
from pymongo import MongoClient
import json

# Conexion directa con la particion de alertas-criticas
consumer = KafkaConsumer(
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='earliest',
    enable_auto_commit=False,
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

# Asignacion manual de la particion
consumer.assign([TopicPartition('alertas-criticas', 0)])

# Conexion con MongoDB
mongo = MongoClient('mongodb://localhost:27017/')
db = mongo['examen_kafka']
coleccion = db['alertas_temperatura']

print("CONSUMIDOR DE ALERTAS INICIADO")
print("Conectado directamente a alertas-criticas")
print("Guardando alertas en MongoDB...")

try:
    for mensaje in consumer:
        dato = mensaje.value

        if dato["temperatura"] > 30:
            resultado = coleccion.insert_one(dato)
            print("ALERTA GUARDADA:", dato)
            print("ID MongoDB:", resultado.inserted_id)
            print("--------------------------------")
        else:
            print("Dato rechazado:", dato)

except KeyboardInterrupt:
    print("\nConsumidor detenido.")

finally:
    consumer.close()
    mongo.close()
