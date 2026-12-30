from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.table(
    name="iot_silver_sdp",
    comment="Validated and deduplicated IoT sensor events"
)
@dp.expect_or_drop(
    "valid_sensor_data",
    """
    event_id IS NOT NULL
    AND device_id IS NOT NULL
    AND event_timestamp IS NOT NULL
    AND temperature BETWEEN -40 AND 85
    AND humidity BETWEEN 0 AND 100
    AND battery_level BETWEEN 0 AND 100
    AND _rescued_data IS NULL
    """    
)
def iot_silver_sdp():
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
        .withWatermark("event_timestamp", "10 minutes")
        .dropDuplicatesWithinWatermark(["event_id"])
    )