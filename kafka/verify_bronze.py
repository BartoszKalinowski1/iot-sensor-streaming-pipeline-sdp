from pyspark.sql import SparkSession
from pyspark.sql import functions as F
spark = (
    SparkSession.builder
    .appName("Verify IoT Bronze")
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
df = spark.read.format("delta").load("/app/data/bronze")
print("Bronze records:", df.count())
df.select(
    "device_id",
    "temperature",
    "partition",
    "offset"
).show(10, truncate=False)
print("Unique events:", df.select("event_id").distinct().count())
spark.stop()
