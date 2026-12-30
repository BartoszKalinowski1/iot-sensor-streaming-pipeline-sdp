from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.table(
    name="sensor_changes_sdp",
    comment="Streaming sensor metadata changes"
)
def sensor_changes_sdp():
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .load("/Volumes/demos_pocs/poc_streaming/iot_landing/sensor_metadata")
        .withColumn(
            "effective_from",
            F.to_timestamp("effective_from")
        )
    )

dp.create_streaming_table(
    name="dim_sensor_sdp",
    comment="SCD Type 2 history of sensor metadata"
)

dp.create_auto_cdc_flow(
    target="dim_sensor_sdp",
    source="sensor_changes_sdp",
    keys=["device_id"],
    sequence_by=F.col("effective_from"),
    stored_as_scd_type=2
)