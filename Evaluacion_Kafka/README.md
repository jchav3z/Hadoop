# Evaluacion Kafka + Spark: Bicing Barcelona

Estudiante: jchav3z
Dashboard: https://datastudio.google.com/reporting/3010fc49-2084-4df5-8f9f-be9392b404cd

Fuente: Citybikes Bicing, https://api.citybik.es/gbfs/2/bicing/station_status.json
Kafka: topic bicing_station_status; 3 particiones; factor de replicacion 1; clave del mensaje station_id.

## Ejecucion
Productor en host Ubuntu:
    ~/kafka-venv/bin/python ~/Hadoop/Evaluacion_Kafka/productor_citybikes.py

Spark 2.4.0 / Scala 2.11. Structured Streaming consume Kafka con esquema explicito y checkpoint propio. Detener solo Spark con Ctrl+C; conservar checkpoint. Para ejecutar, copiar procesamiento_spark.py a /tmp/evaluacion_kafka en spark-master y usar spark-submit con el paquete org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0.

El modo batch conserva la observacion mas reciente por station_id y calcula en Spark bicicletas disponibles, espacios libres, porcentaje = bicicletas / (bicicletas + espacios libres) * 100, estaciones y fecha/hora.

## Entrega
Incluir productor_citybikes.py, procesamiento_spark.py, resultados/indicadores.json y evidencias/kafka.png y evidencias/spark.png. Entregar en Moodle la URL publica del fork. No subir credenciales ni archivos PEM