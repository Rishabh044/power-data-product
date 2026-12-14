"""PySpark session factory with Delta Lake configured."""

from __future__ import annotations

from pyspark.sql import SparkSession


def get_spark(app_name: str = "powerdp", warehouse_dir: str = "spark-warehouse") -> SparkSession:
    """
    Return (or create) a local Spark session with Delta Lake enabled.

    Uses configure_spark_with_delta_pip so the Delta JAR is downloaded
    automatically on first run.  Subsequent runs use the local Maven cache.
    """
    from delta import configure_spark_with_delta_pip  # type: ignore[import-untyped]

    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.warehouse.dir", warehouse_dir)
        # Reduce log noise in local mode
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.adaptive.enabled", "false")
    )

    return configure_spark_with_delta_pip(builder).getOrCreate()


def stop_spark(spark: SparkSession) -> None:
    spark.stop()
