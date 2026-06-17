from __future__ import annotations

from src.config import GeneratorConfig
from src.features.offline import run_offline_features
from src.features.streaming import run_streaming_features
from src.metadata.lineage import emit_pipeline_lineage
from src.storage.clickhouse_store import publish_feature_tables
from src.ingestion.bronze import run_bronze
from src.ingestion.generator.run import generate_all
from src.storage.lakehouse import RunLogger
from src.transformation.gold import run_gold
from src.transformation.silver import run_silver


def _cfg(config_path: str) -> GeneratorConfig:
    return GeneratorConfig.load(config_path)


def _logger(cfg: GeneratorConfig) -> RunLogger:
    return RunLogger(cfg.output_dir)


def _summary(job: str, result: dict | None = None) -> dict:
    payload = {"job": job, "status": "success"}
    if result:
        payload.update({k: v for k, v in result.items() if k != "checks"})
    return payload


def task_generate_raw_data(config_path: str, *, fresh: bool = False) -> dict:
    summary = generate_all(config_path, fresh=fresh)
    return {"job": "generate_raw_data", "status": "success", **summary}


def task_run_bronze(config_path: str) -> dict:
    cfg = _cfg(config_path)
    run_bronze(cfg, _logger(cfg))
    return _summary("bronze")


def task_run_silver(config_path: str) -> dict:
    cfg = _cfg(config_path)
    result = run_silver(cfg, _logger(cfg))
    return _summary("silver", result)


def task_run_gold(config_path: str) -> dict:
    cfg = _cfg(config_path)
    result = run_gold(cfg, _logger(cfg))
    return _summary("gold", result)


def task_run_offline_features(config_path: str) -> dict:
    cfg = _cfg(config_path)
    result = run_offline_features(cfg, _logger(cfg))
    return _summary("offline_features", result)


def task_run_streaming_features(config_path: str) -> dict:
    cfg = _cfg(config_path)
    result = run_streaming_features(cfg, _logger(cfg))
    return _summary("streaming_features", result)


def task_publish_clickhouse(config_path: str) -> dict:
    cfg = _cfg(config_path)
    if not cfg.clickhouse_enabled:
        return {"job": "publish_clickhouse", "status": "skipped", "clickhouse_published": False}
    result = publish_feature_tables(cfg, _logger(cfg))
    return _summary("publish_clickhouse", result)


def task_emit_lineage(config_path: str) -> dict:
    cfg = _cfg(config_path)
    result = emit_pipeline_lineage(cfg, _logger(cfg))
    return _summary("emit_lineage", result)
