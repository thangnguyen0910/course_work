from __future__ import annotations

import shutil
from pathlib import Path

from src.config import GeneratorConfig
from src.storage.clickhouse_store import FEATURE_TABLES, get_client, init_schema

GENERATED_SUBDIRS = ("raw", "stream", "lakehouse", "reports")

# Realtime online state tables written by the Kafka consumer (not part of the
# batch publish, so listed separately for truncation).
REALTIME_TABLES = ("feat_stream_user_online_rt", "feat_stream_ad_online_rt")


def _remove_tree(path: Path) -> bool:
    if not path.exists():
        return False
    shutil.rmtree(path)
    return True


def cleanup_local_data(output_dir: str | Path) -> list[str]:
    """Remove all pipeline-generated directories under output_dir."""
    root = Path(output_dir)
    removed: list[str] = []
    for name in GENERATED_SUBDIRS:
        target = root / name
        if _remove_tree(target):
            removed.append(str(target))
    return removed


def truncate_clickhouse_feature_tables(cfg: GeneratorConfig) -> list[str]:
    """Truncate published feature tables in ClickHouse."""
    client = get_client(cfg)
    init_schema(cfg)
    truncated: list[str] = []
    for table in (*FEATURE_TABLES, *REALTIME_TABLES):
        full_name = f"{cfg.clickhouse_database}.{table}"
        client.command(f"TRUNCATE TABLE IF EXISTS {full_name}")
        truncated.append(full_name)
    return truncated


def cleanup_pipeline_artifacts(
    cfg: GeneratorConfig,
    *,
    clickhouse: bool = False,
    extra_dirs: tuple[str | Path, ...] = (),
) -> dict:
    removed = cleanup_local_data(cfg.output_dir)
    for extra in extra_dirs:
        extra_path = Path(extra)
        if _remove_tree(extra_path):
            removed.append(str(extra_path))

    result: dict = {"removed_paths": removed}

    if clickhouse and cfg.clickhouse_enabled:
        result["clickhouse_truncated"] = truncate_clickhouse_feature_tables(cfg)

    return result
