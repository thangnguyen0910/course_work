from __future__ import annotations

import time
from pathlib import Path

import pandas as pd

from src.config import GeneratorConfig
from src.storage.lakehouse import RunLogger, read_table

FEATURE_TABLES: tuple[str, ...] = (
    "feat_user_offline",
    "feat_ad_offline",
    "feat_training_click",
    "feat_stream_user_online",
    "feat_stream_ad_online",
    "feat_stream_impression_enriched",
)

def _init_sql_path() -> Path:
    return Path(__file__).resolve().parents[2] / "clickhouse" / "init.sql"


def get_client(cfg: GeneratorConfig):
    import clickhouse_connect

    return clickhouse_connect.get_client(
        host=cfg.clickhouse_host,
        port=cfg.clickhouse_port,
        username=cfg.clickhouse_user,
        password=cfg.clickhouse_password,
    )


def init_schema(cfg: GeneratorConfig) -> None:
    client = get_client(cfg)
    sql = _init_sql_path().read_text()
    for statement in sql.split(";"):
        stmt = statement.strip()
        if stmt:
            client.command(stmt)


def _prepare_frame(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    for col in out.columns:
        if pd.api.types.is_datetime64_any_dtype(out[col]):
            out[col] = pd.to_datetime(out[col])
    return out


def publish_table(
    cfg: GeneratorConfig,
    table: str,
    df: pd.DataFrame,
) -> int:
    if df.empty:
        return 0

    client = get_client(cfg)
    full_name = f"{cfg.clickhouse_database}.{table}"
    frame = _prepare_frame(df)

    client.command(f"TRUNCATE TABLE IF EXISTS {full_name}")

    client.insert_df(full_name, frame)
    return len(frame)


def publish_feature_tables(cfg: GeneratorConfig, logger: RunLogger) -> dict:
    started = time.time()
    init_schema(cfg)

    rows_by_table: dict[str, int] = {}
    for table in FEATURE_TABLES:
        try:
            df = read_table(cfg.output_dir, "gold", table)
        except (FileNotFoundError, OSError):
            rows_by_table[table] = 0
            continue
        rows_by_table[table] = publish_table(cfg, table, df)

    total = sum(rows_by_table.values())
    logger.record(
        job="clickhouse_publish",
        table=",".join(FEATURE_TABLES),
        status="success",
        input_rows_count=total,
        output_rows_count=total,
        started=started,
    )
    return {
        "clickhouse_published": True,
        "clickhouse_database": cfg.clickhouse_database,
        "clickhouse_rows": rows_by_table,
        "clickhouse_total_rows": total,
    }
