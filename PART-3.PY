from typing import Tuple
from pyspark.sql.functions import sum, window

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

from common import BOOTSTRAP, get_spark_session , checkpoint_root

order_schema = StructType([
    StructField("order_id", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("unit_price", DoubleType(), True),
    StructField("country", StringType(), True),
    StructField("event_time", StringType(), True),
    StructField("_corrupt_record", StringType(), True),
    StructField("category", StringType(), True),
    StructField("product", StringType(), True)
])


# READ data from 
raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", BOOTSTRAP)
    .option("subscribe", "orders")
    .option("startingOffsets", "earliest")
    .load()
)

# CLEAN DATA READ FROM TOPIC
kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", BOOTSTRAP) \
    .option("subscribe", "clean_orders") \
    .option("checkpointLocation", f"{CHECKPOINT_ROOT}/clean_kafka") \
    .option("startingOffsets", "latest") \
    .load()
# UN-CLEAN DATA READ FROM TOPIC
kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", BOOTSTRAP) \
    .option("subscribe", "unclean_orders") \
    .option("checkpointLocation", f"{CHECKPOINT_ROOT}/unclean_kafka")\
    .option("startingOffsets", "latest") \
    .load()


# 4. Parse JSON
events = raw.select(
    F.from_json(F.col("value").cast("string"),order_schema).alias("data")).select("data.*")

events = (
    events
    .withColumn("event_time", F.to_timestamp("event_time"))
    .withColumn("amount", F.col("quantity") * F.col("unit_price"))
    .filter(F.col("event_time").isNotNull() & F.col("amount").isNotNull())
)

# Watermark + window aggregation
agg = (
    events
    .withWatermark("event_time", "2 minutes")
    .groupBy(F.window("event_time", "1 minute"), "category")
    .agg(
        F.count("*").alias("orders"),
        F.sum("amount").alias("revenue"),
    )
)


# to console using Update mode
query = (
    agg.writeStream
    .format("console")
    .outputMode("update")
    .option("truncate", False)

    #  Configure checkpoint
    .option(
        "checkpointLocation",
        checkpoint_root + "/03_window_update"
    )

    #  Trigger every 15 seconds
    .trigger(processingTime="15 seconds")
    .start()
)

query.awaitTermination()
