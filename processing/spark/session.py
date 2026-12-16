import os

from pyspark.sql import SparkSession

from processing.spark.connectors.s3a import get_s3a_config


def create_spark_session(
    app_name: str = "DataFlow Nexus",
    enable_s3a: bool = False,
) -> SparkSession:
    """Create a configured Spark session."""

    master_url = os.getenv(
        "SPARK_MASTER_URL",
        "local[2]",
    )

    builder = (
        SparkSession.builder.appName(app_name)
        .master(master_url)
        .config(
            "spark.executor.memory",
            os.getenv("SPARK_EXECUTOR_MEMORY", "1g"),
        )
        .config(
            "spark.executor.cores",
            os.getenv("SPARK_EXECUTOR_CORES", "1"),
        )
        .config("spark.cores.max", "2")
        .config(
            "spark.sql.shuffle.partitions",
            os.getenv("SPARK_SHUFFLE_PARTITIONS", "8"),
        )
        .config(
            "spark.default.parallelism",
            os.getenv("SPARK_DEFAULT_PARALLELISM", "8"),
        )
        .config(
            "spark.sql.adaptive.enabled",
            "true",
        )
        .config(
            "spark.sql.session.timeZone",
            "UTC",
        )
        .config(
            "spark.serializer",
            "org.apache.spark.serializer.KryoSerializer",
        )
        .config(
            "spark.sql.parquet.compression.codec",
            "snappy",
        )
    )

    if enable_s3a:
        settings = get_s3a_config()

        for key, value in settings.hadoop_options().items():
            builder = builder.config(
                f"spark.hadoop.{key}",
                value,
            )

    spark = builder.getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    return spark
