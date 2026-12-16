
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType,
    IntegerType
)

from common import BOOTSTRAP, get_spark_session, checkpoint_root

spark = get_spark_session()

# 1. Schema for rejected records
reject_schema = StructType([
    StructField("reject_reason", StringType(), True),
    StructField("raw_value", StringType(), True),
    StructField("source_partition", IntegerType(), True),
    StructField("source_offset", IntegerType(), True)
])

# 2. Read rejected orders from Kafka
raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", BOOTSTRAP)
    .option("subscribe", "orders_rejected")
    .option("startingOffsets", "latest")
    .load()
)

# 3. Parse JSON
rejects = raw.select(
    F.from_json(
        F.col("value").cast("string"),
        reject_schema
    ).alias("data"),
    F.col("timestamp").alias("ts")
).select("data.*","ts")

# 4. Watermark and 1-minute window
agg = (rejects.withWatermark("ts", "1 minute")
    .groupBy(
        F.window("ts", "1 minute"),F.col("reject_reason")
    )
    .agg(F.count("*").alias("rejected"))
)

# 5. Prepare console columns
output = agg.select(
    F.col("window.start").alias("win_start"),
    F.col("window.end").alias("win_end"),
    "reject_reason",
    "rejected"
)

# 6. Console output
query = (
    output.writeStream
    .format("console")
    .outputMode("update")
    .option("truncate", False)
    .option("checkpointLocation", "/tmp/checkpoints/03_window_update")
    .trigger(processingTime="15 seconds")
    .start()
)

query.awaitTermination()
