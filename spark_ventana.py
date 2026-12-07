from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, window, avg
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

spark = SparkSession.builder \
    .appName("PromedioTemperaturaVentana") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

esquema = StructType([
    StructField("sensor_id", StringType(), True),
    StructField("temperatura", DoubleType(), True),
    StructField("timestamp", StringType(), True)
])

print("INICIANDO PROMEDIO DE TEMPERATURA POR VENTANAS")

datos_kafka = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "alertas-criticas") \
    .option("startingOffsets", "latest") \
    .load()

datos = datos_kafka.selectExpr(
    "CAST(value AS STRING) AS valor"
).select(
    from_json(col("valor"), esquema).alias("dato")
).select(
    col("dato.sensor_id").alias("sensor_id"),
    col("dato.temperatura").cast("double").alias("temperatura"),
    to_timestamp(col("dato.timestamp")).alias("timestamp")
).withWatermark("timestamp", "30 seconds")

promedios = datos.groupBy(
    window(col("timestamp"), "30 seconds", "10 seconds"),
    col("sensor_id")
).agg(
    avg("temperatura").alias("temperatura_promedio")
)

consulta = promedios.writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", "false") \
    .trigger(processingTime="10 seconds") \
    .start()

consulta.awaitTermination()
