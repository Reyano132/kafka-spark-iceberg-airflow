from pyspark.sql import SparkSession


def get_spark(app_name: str) -> SparkSession:
    """Spark session; Iceberg catalog settings come from spark-defaults.conf in the image."""
    spark = SparkSession.builder.appName(app_name).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
