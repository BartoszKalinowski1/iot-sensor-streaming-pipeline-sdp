from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.materialized_view(
    name="iot_gold_location_sdp",
    comment="Five-minute sensor metrics enriched with SCD2 location history"
)
def iot_gold_location_sdp():
    silver_df = spark.read.table("iot_silver_sdp")
    dim_df = spark.read.table("dim_sensor_sdp")

    enriched_df = (
        silver_df.alias("s")
        .join(
            dim_df.alias("d"),
            on=(
                (F.col("s.device_id")==F.col("d.device_id"))
                & (F.col("s.event_timestamp") >= F.col("d.__START_AT"))
                & ((F.col("s.event_timestamp") < F.col("d.__END_AT"))
                   | (F.col("d.__END_AT").isNull()))
            ),
            how="left"
        )
        .select(
            F.col("s.event_id"),
            F.col("s.device_id"),
            F.col("s.event_timestamp"),
            F.col("s.temperature"),
            F.col("s.humidity"),
            F.col("d.location").alias("sensor_location")
        )
    )

    return (
        enriched_df
        .groupBy(
            "device_id",
            "sensor_location",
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
            "sensor_location",
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "reading_count",
            "avg_temperature",
            "avg_humidity",
            "min_temperature",
            "max_temperature"
        )
    )