
from pyspark.sql.types import *
from pyspark.sql import functions as F
from common import BOOTSTRAP, get_spark_session

if __name__ == "__main__":

    spark = get_spark_session("01-raw-stream")

    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", "orders")
        .option("maxOffsetsPerTrigger", 20)
        .option("startingOffsets", "earliest")
        .load()
    )

    view = raw.select(
        F.col("key").cast("string").alias("KEY"),
        F.col("value").cast("string").alias("VALUE"),
        "topic", "partition", "offset", "timestamp"
    )

    schema = StructType([
        StructField("user_id", StringType(), True),
        StructField("qty", IntegerType(), True),
        StructField("unit_price", DoubleType(), True),
        StructField("_corrupt_record", StringType(), True)
    ])

    parsed = view.withColumn(
        "data",
        F.from_json(
            "VALUE",
            schema,
            {
                "mode": "PERMISSIVE",
                "columnNameOfCorruptRecord": "_corrupt_record"
            }
        )
    ).select("VALUE", "timestamp", "data.*")

    corrupt_df = parsed.filter(
        (F.col("user_id").isNull()) |
        (F.col("_corrupt_record").isNotNull())
    )

    valid_df = parsed.filter(
        (F.col("user_id").isNotNull()) &
        (F.col("_corrupt_record").isNull())
    ).drop("_corrupt_record")

    # Save corrupt records
    corrupt_q = (
        corrupt_df.writeStream
        .format("delta")
        .outputMode("append")
        .option(
            "checkpointLocation",
            "/opt/jobs/checkpoints/corrupt"
        )
        .start("/opt/jobs/output/corrupt")
    )

    # Save valid records
    valid_q = (
        valid_df.writeStream
        .format("delta")
        .outputMode("append")
        .option(
            "checkpointLocation",
            "/opt/jobs/checkpoints/valid"
        )
        .start("/opt/jobs/output/valid")
    )

    spark.streams.awaitAnyTermination()
