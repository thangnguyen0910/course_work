from __future__ import annotations

import shutil
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from src.storage.lakehouse import table_path


def read_silver_table(spark: SparkSession, output_dir: str, table: str) -> DataFrame:
    path = table_path(output_dir, "silver", table)
    return spark.read.parquet(str(path))


def write_gold_table(
    df: DataFrame,
    output_dir: str,
    table: str,
    *,
    partition_cols: list[str] | None = None,
) -> Path:
    path = table_path(output_dir, "gold", table)
    if path.exists():
        shutil.rmtree(path)

    writer = df.write.mode("overwrite")
    if partition_cols:
        writer.partitionBy(*partition_cols).parquet(str(path))
    else:
        writer.parquet(str(path))

    return path
