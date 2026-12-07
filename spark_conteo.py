from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

spark = SparkSession.builder \
    .appName("ConteoAlertasPorSensor") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

esquema = StructType([
    StructField("sensor_id", StringType(), True),
    StructField("temperatura", DoubleType(), True),
    StructField("timestamp", StringType(), True)
])

print("INICIANDO CONTEO DE ALERTAS POR SENSOR")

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
    col("dato.sensor_id").alias("sensor_id")
)

conteo = datos.groupBy("sensor_id").count()

consulta = conteo.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", "false") \
    .trigger(processingTime="5 seconds") \
    .start()

consulta.awaitTermination()
