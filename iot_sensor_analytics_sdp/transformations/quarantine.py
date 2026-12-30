from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.table(
    name="iot_quarantine_sdp",
    comment="Invalid IoT sensor events with rejection reasons"
)
def iot_quarantine_sdp():
    return (
        spark.readStream.table("iot_bronze_sdp")
        .withColumn(
            "event_timestamp",
            F.to_timestamp("event_timestamp")
        )
        .withColumn(
            "temperature",
            F.col("temperature").cast("double")
        )
        .withColumn(
            "humidity",
            F.col("humidity").cast("double")
        )
        .withColumn(
            "battery_level",
            F.col("battery_level").cast("int")
        )
        .withColumn(
            "rejection_reason",
            F.when(
                F.col("event_id").isNull(), 
                "Missing event_id"
            )
            .when(F.col("device_id").isNull(), 
                  "Missing device_id"
            )
            .when(F.col("event_timestamp").isNull(), 
                  "Invalid timestamp"
            )
            .when(
                F.col("temperature").isNull()
                | ~F.col("temperature").between(-40, 85),
                "Invalid temperature"
            )
            .when(
                F.col("humidity").isNull()
                | ~F.col("humidity").between(0, 100),
                "Invalid humidity"
            )
            .when(
                F.col("battery_level").isNull()
                | ~F.col("battery_level").between(0, 100),
                "Invalid battery level"
            )
            .when(F.col("_rescued_data").isNotNull(), "Rescued data")
        )
        .filter(F.col("rejection_reason").isNotNull())
        .withColumn(
            "quarantine_timestamp",
            F.current_timestamp()
        )
    )