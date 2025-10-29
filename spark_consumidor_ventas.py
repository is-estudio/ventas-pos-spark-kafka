#to_timestamp, from_unixtime
# spark_consumidor_ventas.py
# Consumidor de Spark Structured Streaming que lee el tópico "transacciones_ventas",
# parsea el JSON, calcula métricas por ventana y muestra resultados en consola.

from pyspark.sql import SparkSession  # sesión principal de Spark
from pyspark.sql.types import (       # tipos de datos para el esquema del JSON
    StructType, StructField, StringType, IntegerType, DoubleType, LongType
)
from pyspark.sql.functions import (col, from_json, window, expr, to_timestamp, from_unixtime
)

# 1) Crear la sesión de Spark
spark = (SparkSession.builder
         .appName("ConsumidorVentasStreaming")  # nombre de la app en la UI
         .getOrCreate())
spark.conf.set("spark.sql.shuffle.partitions", "2")

# 2) Bajar el ruido de logs
spark.sparkContext.setLogLevel("WARN")  # niveles: ERROR/WARN/INFO/DEBUG


# 3) Leer desde Kafka como stream
raw = (spark.readStream
       .format("kafka")                                 # conector Kafka
       .option("kafka.bootstrap.servers", "localhost:9092")  # broker
       .option("subscribe", "transacciones_ventas")     # tópico de entrada
       .option("startingOffsets", "latest")             # leer desde lo más reciente
       .load())                                         # DataFrame streaming

# 4) Seleccionar value como STRING (viene en binario) y timestamp de Kafka
lines = raw.selectExpr("CAST(value AS STRING) AS json_str",
                       "timestamp AS kafka_ts")  # marca de tiempo de ingestión


# 5) Definir el esquema esperado del JSON
schema = StructType([
    StructField("tx_id", StringType(), True),        # id de transacción
    StructField("store_id", IntegerType(), True),    # id tienda
    StructField("product_id", IntegerType(), True),  # id producto
    StructField("quantity", IntegerType(), True),    # cantidad
    StructField("price", DoubleType(), True),        # precio
    StructField("timestamp", LongType(), True)       # epoch seconds (evento)
])
# 6) Parsear el JSON y proyectar columnas tipadas
parsed = (lines
          .withColumn("data", from_json(col("json_str"), schema))    # json -> struct
          .select(
              col("data.tx_id").alias("tx_id"),
              col("data.store_id").alias("store_id"),
              col("data.product_id").alias("product_id"),
              col("data.quantity").alias("quantity"),
              col("data.price").alias("price"),
              # convertir epoch(seg) a timestamp real para ventanas por evento
              to_timestamp(from_unixtime(col("data.timestamp"))).alias("event_ts"),
              col("kafka_ts")  # opcional: timestamp de Kafka
          )
          .where(  # filtrar filas inválidas
              "tx_id IS NOT NULL AND store_id IS NOT NULL AND product_id IS NOT NULL "
              "AND quantity IS NOT NULL AND price IS NOT NULL AND event_ts IS NOT NULL"
          )
)
# 7) Calcular revenue por evento
with_rev = parsed.withColumn("revenue", col("quantity") * col("price"))  # cantidad * precio

# 8) Agregación por ventana de 1 minuto + watermark de 2 minutos (exactly-once)
agg = (with_rev
       .withWatermark("event_ts", "1 minutes")                 # tolerancia a retrasos
       .groupBy(window(col("event_ts"), "30 seconds"),           # ventana tumbling 1 min
                col("store_id"), col("product_id"))            # claves de agregación
      .agg(expr("sum(revenue) as sum_revenue"),               # suma de ventas
            expr("count(*) as tx_count"),                      # número de transacciones
            expr("avg(revenue) as avg_ticket"))                # ticket promedio
       .select(
           col("window.start").alias("win_start"),             # inicio de ventana
           col("window.end").alias("win_end"),                 # fin de ventana
           col("store_id"), col("product_id"),
           col("sum_revenue"), col("tx_count"), col("avg_ticket")
       )
)

# 9) Escribir resultados en consola cada 10 s (modo append con watermark)
console_q = (agg.writeStream
             .format("console")                  # salida por consola
             .outputMode("update")               # filas finales por ventana
             .option("truncate", "false")        # no cortar columnas
             .trigger(processingTime="20 seconds")  # micro-batch cada 10 s
             .start())                           # iniciar la query

console_q.awaitTermination()  # esperar terminación (bloqueante)
