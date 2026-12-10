"""Création d'une SparkSession locale, partagée par tous les scripts."""

from pyspark.sql import SparkSession

from src.common.config import SPARK_MASTER, SPARK_SHUFFLE_PARTITIONS


def get_spark(app_name: str = "NIDS", master: str | None = None) -> SparkSession:
    """Retourne une SparkSession locale (ou réutilise celle qui existe déjà)."""
    return (
        SparkSession.builder.appName(app_name)
        .master(master or SPARK_MASTER)
        .config("spark.sql.shuffle.partitions", SPARK_SHUFFLE_PARTITIONS)
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
