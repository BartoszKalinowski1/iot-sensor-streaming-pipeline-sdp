from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, DoubleType, IntegerType
)


spark = (
    SparkSession.builder
    .appName("IoT Kafka to Bronze")
    .master("local[*]")
    .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension"
    )
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog"
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("event_id", StringType()),
    StructField("device_id", StringType()),
    StructField("event_timestamp", StringType()),
    StructField("temperature", DoubleType()),
    StructField("humidity", DoubleType()),
    StructField("battery_level", IntegerType()),
    StructField("location", StringType())
])

kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka-iot-v2:29092")
    .option("subscribe", "iot-sensor-events")
    .option("startingOffsets", "earliest")
    .load()
)

bronze_df = (
    kafka_df
    .select(
        F.from_json(
            F.col("value").cast("string"),
            schema
        ).alias("data"),
        "topic",
        "partition",
        "offset",
        "timestamp"
    )
    .select("data.*", "topic", "partition", "offset", "timestamp")
    .withColumn(
        "ingestion_timestamp",
        F.current_timestamp()
    )
)

query = (
    bronze_df.writeStream
    .format("delta")
    .option(
        "checkpointLocation",
        "/app/data/checkpoints/kafka_bronze"
    )
    .outputMode("append")
    .trigger(availableNow=True)
    .start("/app/data/bronze")
)

query.awaitTermination()

print("Kafka → Bronze completed")

spark.stop()
