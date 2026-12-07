import socket
import threading

DESTINO = ("172.17.0.2", 9092)

def reenviar(origen, destino):
    try:
        while True:
            datos = origen.recv(65536)
            if not datos:
                break
            destino.sendall(datos)
    except:
        pass
    finally:
        origen.close()
        destino.close()

def atender(cliente):
    try:
        kafka = socket.create_connection(DESTINO)
        threading.Thread(
            target=reenviar,
            args=(cliente, kafka),
            daemon=True
        ).start()
        reenviar(kafka, cliente)
    except Exception as error:
        print("Error:", error, flush=True)

servidor = socket.socket()
servidor.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
servidor.bind(("0.0.0.0", 9092))
servidor.listen()

print("Puente Spark-Kafka activo en puerto 9092", flush=True)

while True:
    cliente, direccion = servidor.accept()
    threading.Thread(
        target=atender,
        args=(cliente,),
        daemon=True
    ).start()
