
from pyspark.sql import SparkSession

BOOTSTRAP = "kafka1:19092,kafka2:19092,kafka3:19092"
CHECKPOINT_ROOT = "/opt/jobs/checkpoints"

def get_spark_session(app_name):
    spark = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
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

    spark.sparkContext.setLogLevel("WARN")
    return spark
