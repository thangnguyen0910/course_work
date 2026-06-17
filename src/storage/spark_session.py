from __future__ import annotations

from pyspark.sql import SparkSession

from src.config import GeneratorConfig


def create_spark_session(cfg: GeneratorConfig) -> SparkSession:
    return (
        SparkSession.builder.appName(cfg.spark_app_name)
        .master(cfg.spark_master)
        .config("spark.sql.session.timeZone", cfg.timezone)
        .config("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED")
        .config("spark.sql.parquet.int96RebaseModeInWrite", "CORRECTED")
        .getOrCreate()
    )
