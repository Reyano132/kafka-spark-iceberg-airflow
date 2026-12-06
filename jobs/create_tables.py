"""Create Iceberg namespaces and tables (idempotent). Runs once at stack start-up."""

from lakehouse.spark import get_spark
from lakehouse.tables import create_all

if __name__ == "__main__":
    spark = get_spark("create-tables")
    create_all(spark)
    spark.stop()
