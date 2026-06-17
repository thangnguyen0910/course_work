from pathlib import Path
from typing import Optional
from dataclasses import dataclass, field

import shutil
import pandas as pd
import datetime as dt
import time

LAYERS = ("bronze", "silver", "gold")

class DataQualityError(Exception):
    """Raised when data quality check fails"""

def lake_root(output_dir: str) -> Path:
    return Path(output_dir) / "lakehouse"

def table_path(output_dir: str, layer: str, table: str) -> Path:
    return lake_root(output_dir) / layer / table

def write_table(
    df: pd.DataFrame,
    output_dir: str,
    layer: str,
    table: str,
    partition_cols: Optional[list[str]] = None,
    mode: str = "overwrite"
) -> Path:
    path = table_path(output_dir, layer, table)
    if mode == "overwrite" and path.exists():
        shutil.rmtree(path)

    path.mkdir(parents=True, exist_ok=True)
    if partition_cols:
        df.to_parquet(path, index=False, partition_cols=partition_cols)
    else:
        df.to_parquet(path / "part.parquet", index=False)

    return path

def read_table(output_dir: str, layer: str, table: str) -> pd.DataFrame:
    path = table_path(output_dir, layer, table)
    return pd.read_parquet(path)

def check_unique(df: pd.DataFrame, keys: list[str], table: str, blocking: bool = True) -> dict:
    dup = int(df.duplicated(subset=keys).sum())
    result = {
        "check": "unique",
        "table": table,
        "keys": keys,
        "violations": dup
    }

    return _finish(result, dup, blocking, f"[{table}] {dup} duplicate rows on {keys}")

def _finish(result: dict, violations: int, blocking: bool, message: str) -> dict:
    result["severity"] = _severity(blocking)
    if violations and blocking:
        raise DataQualityError(message)

    return result

def _severity(blocking: bool) -> str:
    return "blocking" if blocking else "warn"

def check_schema_contract(
    df: pd.DataFrame, table: str, declared: list[str], blocking: bool = True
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
    }

    return _finish(result,
                   violations,
                   blocking,
                   f"[{table}] schema drift, missing={missing}, unexpected={unexpected}")

def check_range(df: pd.DataFrame,
    col: str, table: str, low: Optional[float] = None, high: Optional[float] = None, blocking: bool = True) -> dict:

    cur_col = df[col]
    present = cur_col.notna()

    bad = pd.Series(False, index=cur_col.index)
    if low is not None:
        bad |= (present & (cur_col < low))

    if high is not None:
        bad |= (present & (cur_col > high))

    violations = int(bad.sum())
    result = {
        "check": "range", "table": table, "column": col,
        "low": low, "high": high, "violations": violations,
    }

    return _finish(result, violations, blocking, f"[{table}.{col}] {violations} rows outside [{low}, {high}]")

def check_in_set(df: pd.DataFrame, col: str, allowed, table: str, blocking: bool = True) -> dict:
    allowed = list(allowed)
    present = df[col].notna()
    bad_mask = present  & ~df[col].isin(allowed)
    violations = int(bad_mask.sum())
    unexpected = sorted({str(v) for v in df.loc[bad_mask, col].unique()})
    result = {
        "check": "in_set", "table": table, "column": col,
        "allowed": allowed, "violations": violations, "unexpected_values": unexpected,
    }

    return _finish(result, violations, blocking,
                   f"[{table}.{col}] {violations} rows outside allowed set; saw {unexpected}")

def check_not_null(df: pd.DataFrame, cols: list[str], table: str, blocking: bool = True):
    nulls = {c: int(df[c].isna().sum()) for c in cols}
    bad = {c: n for c, n in nulls.items() if n > 0}
    result = {"check": "not_null", "table": table, "violations": bad}
    return _finish(result, len(bad), blocking, f"[{table}] null values in required cols: {bad}")

def check_referential(child: pd.DataFrame, child_key: str, parent: pd.DataFrame, parent_key: str,
                      table: str, blocking: bool = True) -> dict:
    orphans = ~child[child_key].isin(parent[parent_key])

    orphans = int(orphans.sum())
    result = {
        "check": "referential",
        "table": table,
        "child_key": child_key,
        "orphans": orphans,
    }

    return _finish(result, orphans, blocking,
                   f"{table} {orphans} rows in {child_key} not found in parent {parent_key}")

@dataclass
class RunLogger:
    output_dir: str
    rows: list[dict] = field(default_factory=list)

    def record(
        self,
        job: str,
        table: str,
        status: str,
        input_rows_count: int,
        output_rows_count: int,
        started: float,
        error: str = ""
    ) -> None:
        self.rows.append(
            {
                "run_id": dt.datetime.now().strftime("%Y%m%d%H%M%S"),
                "job": job,
                "table": table,
                "status": status,
                "input_rows_count": input_rows_count,
                "output_rows_count": output_rows_count,
                "duration_sec": round(time.time() - started, 3),
                "logged_at": dt.datetime.now().isoformat(timespec="seconds"),
                "error": error
            }
        )