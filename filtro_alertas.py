from kafka import KafkaConsumer, KafkaProducer
import json

# Consumidor: recibe datos de telemetria-bruta
consumer = KafkaConsumer(
    'telemetria-bruta',
    bootstrap_servers=['localhost:9092'],
    group_id='grupo-filtro-alertas',
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

# Productor: envia alertas a alertas-criticas
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda dato: json.dumps(dato).encode('utf-8')
)

print("FILTRO DE ALERTAS INICIADO")
print("Temperaturas mayores a 30 grados seran enviadas.")
print("Esperando mensajes...")

try:
    for mensaje in consumer:
        dato = mensaje.value
        temperatura = dato["temperatura"]

        if temperatura > 30:
            producer.send('alertas-criticas', value=dato)
            producer.flush()

            print("ALERTA ENVIADA:", dato)
        else:
            print("Dato descartado:", dato)

except KeyboardInterrupt:
    print("\nFiltro detenido.")

finally:
    consumer.close()
    producer.close()
