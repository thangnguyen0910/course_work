from src.config import GeneratorConfig
from src.features.offline import run_offline_features
from src.features.streaming import run_streaming_features
from src.metadata.lineage import emit_pipeline_lineage
from src.storage.clickhouse_store import publish_feature_tables
from src.storage.lakehouse import RunLogger


def _skipped_streaming_summary(cfg: GeneratorConfig) -> dict:
    """Zeroed streaming summary for when the Kafka path owns the online features."""
    return {
        "stream_event_rows": 0,
        "stream_user_feat_rows": 0,
        "stream_ad_feat_rows": 0,
        "stream_enriched_rows": 0,
        "stream_positive_rate": 0.0,
        "window_minutes": cfg.stream_feature_window_in_minutes,
        "checks": [],
        "streaming_source": "kafka",
    }


def run_features(cfg: GeneratorConfig, logger: RunLogger) -> dict:
    offline = run_offline_features(cfg, logger)

    # In "kafka" mode the online features are produced by the streaming consumer
    # (run_producer + run_consumer), so the batch streaming job is skipped here.
    if cfg.stream_source == "kafka":
        streaming = _skipped_streaming_summary(cfg)
    else:
        streaming = run_streaming_features(cfg, logger)

    clickhouse: dict = {}
    if cfg.clickhouse_enabled:
        clickhouse = publish_feature_tables(cfg, logger)

    lineage = emit_pipeline_lineage(cfg, logger)

    all_checks = offline["checks"] + streaming["checks"]
    warnings = [
        c for c in all_checks if c.get("severity") == "warn" and c.get("violations")
    ]

    return {
        "user_feat_rows": offline["user_feat_rows"],
        "ad_feat_rows": offline["ad_feat_rows"],
        "training_rows": offline["training_rows"],
        "training_positive_rate": offline["training_positive_rate"],
        "stream_event_rows": streaming["stream_event_rows"],
        "stream_user_feat_rows": streaming["stream_user_feat_rows"],
        "stream_ad_feat_rows": streaming["stream_ad_feat_rows"],
        "stream_enriched_rows": streaming["stream_enriched_rows"],
        "stream_positive_rate": streaming["stream_positive_rate"],
        "window_minutes": streaming["window_minutes"],
        "num_checks_run": len(all_checks),
        "num_warnings": len(warnings),
        **clickhouse,
        **lineage,
    }
