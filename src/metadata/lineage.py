from __future__ import annotations

import time

from src.config import GeneratorConfig
from src.metadata.datasets import LINEAGE_EDGES, dataset_registry
from src.storage.lakehouse import RunLogger


def _emitter(cfg: GeneratorConfig):
    from datahub.emitter.rest_emitter import DatahubRestEmitter

    return DatahubRestEmitter(
        gms_server=cfg.datahub_gms_url,
        token=cfg.datahub_token or None,
    )


def _dataset_urn(cfg: GeneratorConfig, key: str) -> str:
    from datahub.emitter.mce_builder import make_dataset_urn

    ref = dataset_registry(cfg)[key]
    return make_dataset_urn(platform=ref.platform, name=ref.name, env=cfg.datahub_env)


def emit_pipeline_lineage(cfg: GeneratorConfig, logger: RunLogger) -> dict:
    if not cfg.datahub_enabled:
        return {"datahub_lineage_emitted": False}

    started = time.time()
    try:
        return _emit_lineage(cfg, logger, started)
    except Exception as exc:
        if cfg.datahub_fail_open:
            logger.record(
                job="datahub_lineage",
                table="pipeline_lineage",
                status="warn",
                input_rows_count=0,
                output_rows_count=0,
                started=started,
                error=str(exc),
            )
            return {"datahub_lineage_emitted": False, "datahub_error": str(exc)}
        raise


def _emit_lineage(cfg: GeneratorConfig, logger: RunLogger, started: float) -> dict:
    emitter = _emitter(cfg)
    registry = dataset_registry(cfg)

    from datahub.emitter.mcp import MetadataChangeProposalWrapper
    from datahub.metadata.schema_classes import DatasetPropertiesClass

    datasets_emitted = 0
    for key, ref in registry.items():
        if cfg.clickhouse_enabled is False and key.startswith("clickhouse."):
            continue
        mcp = MetadataChangeProposalWrapper(
            entityUrn=_dataset_urn(cfg, key),
            aspect=DatasetPropertiesClass(
                name=key,
                description=ref.description,
                customProperties={"project": "ad_recommendation"},
            ),
        )
        emitter.emit_mcp(mcp)
        datasets_emitted += 1

    from collections import defaultdict

    from datahub.metadata.schema_classes import (
        DatasetLineageTypeClass,
        UpstreamClass,
        UpstreamLineageClass,
    )

    # Group edges by downstream: UpstreamLineage is a full aspect, so all
    # upstreams for a dataset must be emitted together (one MCP per downstream),
    # otherwise each emit would overwrite the previous upstream list.
    edges_by_downstream: dict[str, list[str]] = defaultdict(list)
    for downstream, upstream in LINEAGE_EDGES:
        if not cfg.clickhouse_enabled and (
            downstream.startswith("clickhouse.") or upstream.startswith("clickhouse.")
        ):
            continue
        edges_by_downstream[downstream].append(upstream)

    lineage_emitted = 0
    for downstream, upstreams in edges_by_downstream.items():
        upstream_objs = [
            UpstreamClass(
                dataset=_dataset_urn(cfg, upstream),
                type=DatasetLineageTypeClass.TRANSFORMED,
            )
            for upstream in upstreams
        ]
        lineage_mcp = MetadataChangeProposalWrapper(
            entityUrn=_dataset_urn(cfg, downstream),
            aspect=UpstreamLineageClass(upstreams=upstream_objs),
        )
        emitter.emit_mcp(lineage_mcp)
        lineage_emitted += len(upstreams)

    emitter.close()

    logger.record(
        job="datahub_lineage",
        table="pipeline_lineage",
        status="success",
        input_rows_count=lineage_emitted,
        output_rows_count=datasets_emitted,
        started=started,
    )
    return {
        "datahub_lineage_emitted": True,
        "datahub_gms_url": cfg.datahub_gms_url,
        "datahub_datasets": datasets_emitted,
        "datahub_lineage_edges": lineage_emitted,
    }
