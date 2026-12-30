from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.materialized_view(
    name="iot_gold_sdp",
    comment="Five-minute IoT sensor aggregations"
)
def materialized_view():
    return (
        spark.read.table("iot_silver_sdp")
        .groupBy(
            F.col("device_id"),
            F.window("event_timestamp", "5 minutes")
        )
        .agg(
            F.count("*").alias("reading_count"),
            F.round(F.avg("temperature"), 2).alias("avg_temperature"),
            F.round(F.avg("humidity"), 2).alias("avg_humidity"),
            F.min("temperature").alias("min_temperature"),
            F.max("temperature").alias("max_temperature")
        )
        .select(
            "device_id",
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "reading_count",
            "avg_temperature",
            "avg_humidity",
            "min_temperature",
            "max_temperature"
        )
    )