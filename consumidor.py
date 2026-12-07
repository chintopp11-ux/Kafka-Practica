
from kafka import KafkaConsumer

# Conectarse al Topic de Kafka
consumidor = KafkaConsumer(
    'compras',
    bootstrap_servers='localhost:9092',
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id='grupo_compras',
    value_deserializer=lambda mensaje: mensaje.decode('utf-8')
)

print("CONSUMIDOR DE KAFKA INICIADO")
print("Esperando mensajes...\n")

# Recibir mensajes continuamente
try:
    for mensaje in consumidor:
        print("Mensaje recibido:", mensaje.value)

except KeyboardInterrupt:
    print("\nConsumidor detenido.")

finally:
    consumidor.close()
