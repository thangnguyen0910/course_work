from __future__ import annotations

from pyspark.sql import DataFrame

from src.storage.lakehouse import DataQualityError


def check_unique_spark(df: DataFrame, keys: list[str], table: str, blocking: bool = True) -> dict:
    total = df.count()
    distinct = df.select(*keys).distinct().count()
    violations = total - distinct
    result = {
        "check": "unique",
        "table": table,
        "keys": keys,
        "violations": violations,
        "severity": "blocking" if blocking else "warn",
    }
    if violations and blocking:
        raise DataQualityError(f"[{table}] {violations} duplicate rows on {keys}")
    return result


def check_referential_spark(
    child: DataFrame,
    child_key: str,
    parent: DataFrame,
    parent_key: str,
    table: str,
    blocking: bool = True,
) -> dict:
    orphans = child.join(parent.select(parent_key), on=child_key, how="left_anti").count()
    result = {
        "check": "referential",
        "table": table,
        "child_key": child_key,
        "orphans": orphans,
        "severity": "blocking" if blocking else "warn",
    }
    if orphans and blocking:
        raise DataQualityError(
            f"{table} {orphans} rows in {child_key} not found in parent {parent_key}"
        )
    return result


def check_schema_contract_spark(
    df: DataFrame, table: str, declared: list[str], blocking: bool = True
) -> dict:
    actual = set(df.columns)
    expected = set(declared)
    missing = sorted(expected - actual)
    unexpected = sorted(actual - expected)
    violations = len(missing) + len(unexpected)
    result = {
        "check": "schema_contract",
        "table": table,
        "missing_columns": missing,
        "unexpected_columns:": unexpected,
        "violations": violations,
        "severity": "blocking" if blocking else "warn",
    }
    if violations and blocking:
        raise DataQualityError(f"[{table}] schema contract failed: missing={missing} unexpected={unexpected}")
    return result
