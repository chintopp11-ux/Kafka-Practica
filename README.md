# Práctica: Implementación de Apache Kafka con Python y Node.js

## 1. Introducción

En esta práctica se implementó Apache Kafka para comprender el funcionamiento de los sistemas de procesamiento de datos en tiempo real (Streaming).

Se creó un entorno local utilizando Docker y se desarrollaron productores y consumidores con Python y Node.js para enviar y recibir mensajes mediante un topic.

## 2. Objetivo

Comprender la arquitectura y el funcionamiento de Apache Kafka mediante la creación de productores y consumidores, comprobando la transmisión de mensajes en tiempo real.

## 3. Tecnologías utilizadas

- Apache Kafka 4.4.0
- Docker
- Python
- Librería kafka-python
- Node.js 26.14.0
- KafkaJS 2.2.4
- PowerShell

## 4. Conceptos principales

- **Producer (Productor):** aplicación encargada de enviar mensajes a Kafka.
- **Consumer (Consumidor):** aplicación que recibe y procesa los mensajes.
- **Topic:** categoría donde se almacenan los mensajes.
- **Broker:** servidor que administra los mensajes y los topics de Kafka.
- **Streaming:** procesamiento continuo de información conforme se generan nuevos datos.
- **Batch:** procesamiento de un conjunto de datos acumulados.

## 5. Configuración de Kafka

Se utilizó Docker para ejecutar Apache Kafka en un contenedor llamado `kafka-lab`.

Se configuró Kafka en modo KRaft, utilizando el puerto 9092 para las conexiones.

Para crear el topic se utilizó el siguiente comando:

```powershell
docker exec kafka-lab /opt/kafka/bin/kafka-topics.sh --create --topic compras --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

Para verificar los topics:

```powershell
docker exec kafka-lab /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092
```

## 6. Implementación con Python

Se instalaron las dependencias:

```powershell
python -m pip install kafka-python
```

Se desarrollaron dos programas:

- `productor.py`: envía mensajes de compras al topic `compras`.
- `consumidor.py`: recibe los mensajes enviados al topic.

## 7. Implementación con Node.js

Se inicializó el proyecto y se instaló KafkaJS:

```powershell
npm init -y
npm install kafkajs
```

Se desarrollaron dos programas:

- `productor.js`: envía mensajes utilizando KafkaJS.
- `consumidor.js`: recibe los mensajes del topic `compras`.

## 8. Pruebas realizadas

Se enviaron mensajes de ejemplo relacionados con compras de productos, como laptops, celulares, tabletas, computadoras, cámaras e impresoras.

Se realizaron las siguientes pruebas:

1. Envío de mensajes mediante la consola de Kafka.
2. Recepción de mensajes mediante el consumidor de consola.
3. Envío y recepción utilizando Python.
4. Envío y recepción utilizando Node.js.
5. Prueba de transmisión en tiempo real mediante dos ventanas de PowerShell.

## 9. Resultados

Se comprobó que Apache Kafka recibió y almacenó los mensajes enviados por los productores.

Los consumidores de Python y Node.js lograron recuperar los mensajes del topic `compras`.

También se comprobó que, al enviar nuevos mensajes, los consumidores activos los recibían sin necesidad de reiniciarse.

## 10. Conclusión

La práctica permitió comprender la importancia de Apache Kafka en los sistemas de procesamiento de datos en tiempo real.

Se identificó la función de los productores, consumidores, topics y brokers, además de comprobar que diferentes lenguajes de programación pueden comunicarse mediante Kafka.

Finalmente, se comprobó el funcionamiento de una arquitectura de mensajería utilizando Python y Node.js, fortaleciendo los conocimientos sobre procesamiento Streaming.

