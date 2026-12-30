from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.table(
    name="iot_bronze_sdp",
    comment="Raw IoT sensor events ingested using Auto Loader"
)
def iot_bronze_sdp():
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load("/Volumes/demos_pocs/poc_streaming/iot_landing/incoming")
    )