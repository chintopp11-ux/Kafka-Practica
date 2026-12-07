# Examen de Kafka - IoT, Alertas y Spark Streaming

Repositorio: https://github.com/chintopp11-ux/Kafka-Practica

## Descripcion
Proyecto academico de procesamiento de datos en tiempo real con Apache Kafka, Python, MongoDB y Apache Spark.

## Actividad 1: Enriquecimiento IoT
- productor_iot.py: genera lecturas de temperatura de cuatro sensores.
- consumidor_iot.py: agrega ubicacion y responsable y guarda los datos en MongoDB.
- Topic: telemetria-iot.
- Coleccion: telemetria_enriquecida.

## Actividad 2: Pipeline de alertas
- productor_sensor.py: genera lecturas de temperatura.
- filtro_alertas.py: envia solamente temperaturas mayores a 30 grados.
- consumidor_mongodb.py: guarda las alertas en MongoDB.
- Topics: telemetria-bruta y alertas-criticas.
- Coleccion: alertas_temperatura.

## Actividad 3: Spark Structured Streaming
- spark_conteo.py: cuenta las alertas por sensor.
- spark_ventana.py: calcula promedios por sensor usando ventanas de 30 segundos y desplazamiento de 10 segundos.
- puente_kafka.py: permite la comunicacion entre Spark y Kafka en Docker.

## Tecnologias
- Apache Kafka 4.4.0
- Python 3.13
- MongoDB 7
- Apache Spark 3.5.0
- Docker
- PySpark
- kafka-python-ng
- PyMongo

## Evidencias
La carpeta evidencias contiene capturas de las tres actividades: enriquecimiento IoT, filtrado de alertas, almacenamiento en MongoDB y resultados de Spark Streaming.

## Instalacion
Instalar dependencias con: pip install kafka-python-ng pymongo

## Autor
Proyecto academico de procesamiento de datos en tiempo real.
