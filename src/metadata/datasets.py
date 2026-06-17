from __future__ import annotations

from dataclasses import dataclass

from src.config import GeneratorConfig


@dataclass(frozen=True)
class DatasetRef:
    platform: str
    name: str
    description: str = ""


def _datasets(cfg: GeneratorConfig) -> dict[str, DatasetRef]:
    root = cfg.output_dir
    ch_db = cfg.clickhouse_database
    return {
        # Raw landing
        "raw.user_profile": DatasetRef("file", f"{root}/raw/user_profile", "Generated user profiles"),
        "raw.ad_content": DatasetRef("file", f"{root}/raw/ad_content", "Generated ad catalog"),
        "raw.user_ad_interactions": DatasetRef(
            "file", f"{root}/raw/user_ad_interactions", "Offline batch interaction events"
        ),
        "raw.stream_interactions": DatasetRef(
            "file", f"{root}/stream/user_ad_interactions", "Streaming JSONL interaction events"
        ),
        # Bronze
        "bronze.raw_user_profile": DatasetRef(
            "file", f"{root}/lakehouse/bronze/raw_user_profile", "Bronze user profiles"
        ),
        "bronze.raw_ad_content": DatasetRef(
            "file", f"{root}/lakehouse/bronze/raw_ad_content", "Bronze ad catalog"
        ),
        "bronze.raw_user_ad_interactions": DatasetRef(
            "file", f"{root}/lakehouse/bronze/raw_user_ad_interactions", "Bronze offline interactions"
        ),
        "bronze.raw_stream_interactions": DatasetRef(
            "file", f"{root}/lakehouse/bronze/raw_stream_interactions", "Bronze stream interactions"
        ),
        # Silver
        "silver.stg_user_profile": DatasetRef(
            "file", f"{root}/lakehouse/silver/stg_user_profile", "Cleaned user dimension"
        ),
        "silver.stg_ad_content": DatasetRef(
            "file", f"{root}/lakehouse/silver/stg_ad_content", "Cleaned ad dimension"
        ),
        "silver.stg_user_ad_interactions": DatasetRef(
            "file", f"{root}/lakehouse/silver/stg_user_ad_interactions", "Unified interaction events"
        ),
        # Gold
        "gold.dim_user": DatasetRef("file", f"{root}/lakehouse/gold/dim_user", "User dimension"),
        "gold.dim_ad": DatasetRef("file", f"{root}/lakehouse/gold/dim_ad", "Ad dimension"),
        "gold.dim_date": DatasetRef("file", f"{root}/lakehouse/gold/dim_date", "Date dimension"),
        "gold.dim_event_type": DatasetRef(
            "file", f"{root}/lakehouse/gold/dim_event_type", "Event type dimension"
        ),
        "gold.fact_interaction": DatasetRef(
            "file", f"{root}/lakehouse/gold/fact_interaction", "Interaction fact table"
        ),
        "gold.obt_ad_performance_daily": DatasetRef(
            "file", f"{root}/lakehouse/gold/obt_ad_performance_daily", "Daily ad performance OBT"
        ),
        # ML features (parquet)
        "gold.feat_user_offline": DatasetRef(
            "file", f"{root}/lakehouse/gold/feat_user_offline", "Offline user ML features"
        ),
        "gold.feat_ad_offline": DatasetRef(
            "file", f"{root}/lakehouse/gold/feat_ad_offline", "Offline ad ML features"
        ),
        "gold.feat_training_click": DatasetRef(
            "file", f"{root}/lakehouse/gold/feat_training_click", "Click-prediction training set"
        ),
        "gold.feat_stream_user_online": DatasetRef(
            "file", f"{root}/lakehouse/gold/feat_stream_user_online", "Streaming user online features"
        ),
        "gold.feat_stream_ad_online": DatasetRef(
            "file", f"{root}/lakehouse/gold/feat_stream_ad_online", "Streaming ad online features"
        ),
        "gold.feat_stream_impression_enriched": DatasetRef(
            "file",
            f"{root}/lakehouse/gold/feat_stream_impression_enriched",
            "Enriched stream impressions for inference",
        ),
        # ClickHouse feature store mirrors
        "clickhouse.feat_user_offline": DatasetRef(
            "clickhouse", f"{ch_db}.feat_user_offline", "ClickHouse user offline features"
        ),
        "clickhouse.feat_ad_offline": DatasetRef(
            "clickhouse", f"{ch_db}.feat_ad_offline", "ClickHouse ad offline features"
        ),
        "clickhouse.feat_training_click": DatasetRef(
            "clickhouse", f"{ch_db}.feat_training_click", "ClickHouse training set"
        ),
        "clickhouse.feat_stream_user_online": DatasetRef(
            "clickhouse", f"{ch_db}.feat_stream_user_online", "ClickHouse stream user features"
        ),
        "clickhouse.feat_stream_ad_online": DatasetRef(
            "clickhouse", f"{ch_db}.feat_stream_ad_online", "ClickHouse stream ad features"
        ),
        "clickhouse.feat_stream_impression_enriched": DatasetRef(
            "clickhouse",
            f"{ch_db}.feat_stream_impression_enriched",
            "ClickHouse enriched stream impressions",
        ),
    }


# (downstream, upstream) — downstream depends on upstream
LINEAGE_EDGES: tuple[tuple[str, str], ...] = (
    # Bronze ingest
    ("bronze.raw_user_profile", "raw.user_profile"),
    ("bronze.raw_ad_content", "raw.ad_content"),
    ("bronze.raw_user_ad_interactions", "raw.user_ad_interactions"),
    ("bronze.raw_stream_interactions", "raw.stream_interactions"),
    # Silver
    ("silver.stg_user_profile", "bronze.raw_user_profile"),
    ("silver.stg_ad_content", "bronze.raw_ad_content"),
    ("silver.stg_user_ad_interactions", "bronze.raw_user_ad_interactions"),
    ("silver.stg_user_ad_interactions", "bronze.raw_stream_interactions"),
    # Gold dimensions & fact
    ("gold.dim_user", "silver.stg_user_profile"),
    ("gold.dim_ad", "silver.stg_ad_content"),
    ("gold.dim_date", "silver.stg_user_ad_interactions"),
    ("gold.dim_event_type", "silver.stg_user_ad_interactions"),
    ("gold.fact_interaction", "silver.stg_user_ad_interactions"),
    ("gold.fact_interaction", "gold.dim_user"),
    ("gold.fact_interaction", "gold.dim_ad"),
    ("gold.fact_interaction", "gold.dim_date"),
    ("gold.fact_interaction", "gold.dim_event_type"),
    ("gold.obt_ad_performance_daily", "gold.fact_interaction"),
    ("gold.obt_ad_performance_daily", "gold.dim_ad"),
    # Offline ML features (from raw batch)
    ("gold.feat_user_offline", "raw.user_ad_interactions"),
    ("gold.feat_ad_offline", "raw.user_ad_interactions"),
    ("gold.feat_training_click", "raw.user_ad_interactions"),
    ("gold.feat_training_click", "gold.feat_user_offline"),
    ("gold.feat_training_click", "gold.feat_ad_offline"),
    # Streaming ML features (from raw stream)
    ("gold.feat_stream_user_online", "raw.stream_interactions"),
    ("gold.feat_stream_ad_online", "raw.stream_interactions"),
    ("gold.feat_stream_impression_enriched", "raw.stream_interactions"),
    ("gold.feat_stream_impression_enriched", "gold.feat_user_offline"),
    ("gold.feat_stream_impression_enriched", "gold.feat_ad_offline"),
    ("gold.feat_stream_impression_enriched", "gold.feat_stream_user_online"),
    ("gold.feat_stream_impression_enriched", "gold.feat_stream_ad_online"),
    # ClickHouse publish mirrors parquet gold features
    ("clickhouse.feat_user_offline", "gold.feat_user_offline"),
    ("clickhouse.feat_ad_offline", "gold.feat_ad_offline"),
    ("clickhouse.feat_training_click", "gold.feat_training_click"),
    ("clickhouse.feat_stream_user_online", "gold.feat_stream_user_online"),
    ("clickhouse.feat_stream_ad_online", "gold.feat_stream_ad_online"),
    ("clickhouse.feat_stream_impression_enriched", "gold.feat_stream_impression_enriched"),
)


def dataset_registry(cfg: GeneratorConfig) -> dict[str, DatasetRef]:
    return _datasets(cfg)
