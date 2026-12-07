
from kafka import KafkaProducer
import time

# Conectarse con Kafka
productor = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda mensaje: mensaje.encode('utf-8')
)

print("PRODUCTOR DE KAFKA INICIADO")

# Mensajes que enviaremos
compras = [
    "Compra 4: Cliente 104 compro una tablet",
    "Compra 5: Cliente 105 compro una computadora",
    "Compra 6: Cliente 106 compro unos zapatos"
]

# Enviar mensajes
for compra in compras:
    productor.send('compras', compra)
    print("Mensaje enviado:", compra)
    time.sleep(1)

# Confirmar el envío
productor.flush()
productor.close()

print("Todos los mensajes fueron enviados correctamente.")
