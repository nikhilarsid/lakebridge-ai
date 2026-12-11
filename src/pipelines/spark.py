import os

from pyspark.sql import SparkSession

from src.config import Settings


def spark_session(config: Settings) -> SparkSession:
    if not config.local:
        return SparkSession.builder.getOrCreate()
    from delta import configure_spark_with_delta_pip

    builder = (
        SparkSession.builder.master("local[2]")
        .appName("lakebridge-ai")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.databricks.delta.snapshotPartitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
    )
    if jars := os.environ.get("LAKEBRIDGE_DELTA_JARS"):
        return builder.config("spark.jars", jars).getOrCreate()
    return configure_spark_with_delta_pip(builder).getOrCreate()


def exists(spark: SparkSession, path: str) -> bool:
    jvm = spark._jvm
    uri = jvm.org.apache.hadoop.fs.Path(path)
    return uri.getFileSystem(spark._jsc.hadoopConfiguration()).exists(uri)
