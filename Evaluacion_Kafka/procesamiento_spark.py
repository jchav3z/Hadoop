from __future__ import print_function
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, row_number, sum as sum_, countDistinct, when, lit, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, LongType
from pyspark.sql.window import Window

TOPIC = "bicing_station_status"
RAW_PATH = "file:///tmp/evaluacion_kafka/raw_stream"
CHECKPOINT = "file:///tmp/evaluacion_kafka/checkpoint"
# Defino los campos que espero recibir en cada mensaje.
SCHEMA = StructType([
    StructField("station_id", StringType(), True),
    StructField("num_bikes_available", LongType(), True),
    StructField("num_docks_available", LongType(), True),
    StructField("last_reported", LongType(), True),
    StructField("captured_at", LongType(), True),
])

spark = SparkSession.builder.appName("EvaluacionBicing").getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")
mode = sys.argv[1] if len(sys.argv) > 1 else "stream"

# En modo stream leo Kafka y guardo los eventos capturados.
if mode == "stream":
    kafka = (spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .load())
    # Convierto el valor de Kafka desde JSON a columnas Spark.
    parsed = kafka.select(from_json(col("value").cast("string"), SCHEMA).alias("e")).select("e.*")
    # Dejo solo registros con los campos necesarios para el analisis.
    valid = parsed.filter(col("station_id").isNotNull() & col("num_bikes_available").isNotNull() & col("num_docks_available").isNotNull())
    # Uso una ruta de salida y un checkpoint propios para esta consulta.
    query = (valid.writeStream.format("json")
        .outputMode("append")
        .option("path", RAW_PATH)
        .option("checkpointLocation", CHECKPOINT)
        .trigger(processingTime="30 seconds")
        .start())
    print("Structured Streaming activo; topic=%s; checkpoint=%s" % (TOPIC, CHECKPOINT))
    query.awaitTermination()
elif mode == "batch":
    if len(sys.argv) < 3:
        raise ValueError("Uso: procesamiento_spark.py batch <directorio_salida_nuevo>")
    output_path = sys.argv[2]
    data = spark.read.schema(SCHEMA).json(RAW_PATH).filter(col("station_id").isNotNull())
    # Ordeno por estacion y fecha para conservar la observacion mas reciente.
    window = Window.partitionBy("station_id").orderBy(col("last_reported").desc(), col("captured_at").desc())
    latest = data.withColumn("rn", row_number().over(window)).filter(col("rn") == 1).drop("rn")
    # Sumo bicicletas y espacios libres una sola vez por estacion.
    totals = latest.agg(
        countDistinct("station_id").alias("cantidad_estaciones_analizadas"),
        sum_("num_bikes_available").alias("total_bicicletas_disponibles"),
        sum_("num_docks_available").alias("total_espacios_libres"),
    )
    bikes = col("total_bicicletas_disponibles")
    docks = col("total_espacios_libres")
    # Calculo la ocupacion con los totales de esas mismas estaciones.
    result = totals.withColumn(
        "porcentaje_ocupacion",
        when((bikes + docks) > 0, bikes * lit(100.0) / (bikes + docks))
    ).withColumn("fecha_hora_calculo", current_timestamp())
    # Muestro los indicadores y luego guardo el resultado JSON.
    print("INDICADORES=" + result.toJSON().first())
    result.coalesce(1).write.json(output_path)
    print("JSON escrito en " + output_path)
else:
    raise ValueError("Modo debe ser stream o batch")
spark.stop()