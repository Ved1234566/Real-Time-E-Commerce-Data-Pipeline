
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType, IntegerType, StringType,
    StructField, StructType
)

from common import BOOTSTRAP, get_spark_session, CHECKPOINT_ROOT


# 1. Define order schema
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


# 2. Parse incoming Kafka JSON
def split_clean_rejected(raw):

    parsed = raw.select(
        F.col("value").cast("string").alias("raw_value"),
        F.from_json(
            F.col("value").cast("string"),
            order_schema,
            {"mode": "PERMISSIVE"}
        ).alias("o"),
        F.col("partition").alias("source_partition"),
        F.col("offset").alias("source_offset")
    ).select(
        "raw_value",
        "source_partition",
        "source_offset",
        "o.*"
    )

    return parsed


if __name__ == "__main__":

    # 3. Create Spark session
    spark = get_spark_session("02-parse-clean")

    # 4. Read data from Kafka
    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", "orders")
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 20)
        .load()
    )

    # 5. Parse JSON
    parsed = split_clean_rejected(raw)

    # 6. Handle NULL values
    checked = (
        parsed
        .withColumn("order_id", F.coalesce(F.col("order_id"), F.lit("UNKNOWN")))
        .withColumn("user_id", F.coalesce(F.col("user_id"), F.lit("UNKNOWN")))
        .withColumn("quantity", F.coalesce(F.col("quantity"), F.lit(0)))
        .withColumn("unit_price", F.coalesce(F.col("unit_price"), F.lit(0.0)))
        .withColumn("category", F.coalesce(F.col("category"), F.lit("UNKNOWN")))
        .withColumn("event_time", F.coalesce(F.col("event_time"), F.lit("UNKNOWN")))
    )

    # 7. Clean DataFrame
    df_clean = checked.filter(
        (F.col("order_id") != "UNKNOWN") &
        (F.col("user_id") != "UNKNOWN") &
        (F.col("quantity") > 0) &
        (F.col("unit_price") > 0) &
        (F.col("event_time") != "UNKNOWN") &
        (F.col("_corrupt_record").isNull())
    )

    # 8. Unclean DataFrame
    df_unclean = checked.filter(
        (F.col("order_id") == "UNKNOWN") |
        (F.col("user_id") == "UNKNOWN") |
        (F.col("quantity") <= 0) |
        (F.col("unit_price") <= 0) |
        (F.col("event_time") == "UNKNOWN") |
        (F.col("_corrupt_record").isNotNull())
    )

    # 9. Write clean records to Kafka
    clean_query = (
        df_clean
        .selectExpr(
            "CAST(order_id AS STRING) AS key",
            "to_json(struct(*)) AS value"
        )
        .writeStream
        .format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("topic", "clean_orders")
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/clean_kafka")
        .outputMode("append")
        .start()
    )

    # 10. Write unclean records to Kafka
    unclean_query = (
        df_unclean
        .selectExpr(
            "CAST(order_id AS STRING) AS key",
            "to_json(struct(*)) AS value"
        )
        .writeStream
        .format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("topic", "unclean_orders")
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/unclean_kafka")
        .outputMode("append")
        .start()
    )

    # 11. Display clean records in console
    q_console = (
        df_clean.writeStream
        .format("console")
        .queryName("clean_console")
        .outputMode("append")
        .option("truncate", False)
        .option("numRows", 10)
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/clean_console")
        .trigger(processingTime="10 seconds")
        .start()
    )

    # 12. Keep streaming queries running
    spark.streams.awaitAnyTermination()
