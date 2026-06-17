from __future__ import annotations 

import datetime as dt 
import os
from dataclasses import dataclass, field 
from typing import Any
from pathlib import Path

import yaml 

def _geo_skew_top_countries(raw: dict[str, Any]) -> list[str]:
    top_countries = raw.get("geo_skew_top_countries")
    if top_countries is None:
        return ["US"]

    return top_countries

def _parse_date(date_str: str) -> dt.date: 
    return dt.datetime.strptime(date_str, "%Y-%m-%d").date()


def _parse_window(window: str) -> tuple[dt.time, dt.time]:
    start_time_str, end_time_str = window.split("-")
    start = dt.datetime.strptime(start_time_str.strip(), "%H:%M").time()
    end = dt.datetime.strptime(end_time_str.strip(), "%H:%M").time()

    return start, end 

@dataclass 
class GeneratorConfig:

    raw: dict[str, Any] = field(default_factory = dict)

    random_seed: int = 42 
    output_dir: str = "data"
    timezone: str = "UTC"
    
    # volume 
    n_users: int = 500 
    n_ads: int = 800
    days_history: int = 60 
    offline_interactions_per_day: int = 40000
    reference_date: dt.date = field(default_factory=dt.date.today)

    # skew data
    ad_popularity_zipf_s: float = 1.25 
    geo_skew_top_countries: list[str] = field(default_factory=lambda: ["US"])
    geo_skew_ratio: float = 0.55 
    category_skew_ratio: float = 0.6 
    user_activity_zipf_s: float = 1.1 

    # business rate 
    base_ctr: float = 0.04 # click-through rate: Among 100 people saw the ads, 4 will click
    base_cvr: float = 0.06 # conversion rate: among 100 people clicked the ads, 6 will buy
    ctr_position_decay: float = 0.85 # position bias: uses to normalize the ctr -> hence, will not recommend the same ads in top slots

    # streaming 
    base_events_per_min: int = 120 # number of events/min 
    burst_multiplier: int = 25 
    burst_windows: list[tuple[dt.time, dt.time]] = field(default_factory=list)
    stream_start_time: dt.time = dt.time(11, 50)
    stream_minutes: int = 120 

    stream_feature_window_in_minutes: int = 60 # for streaming online store feature

    # Streaming transport for the online feature path:
    #   "file"  -> batch pandas job reads the generated JSONL (default)
    #   "kafka" -> producer replays events to Kafka, consumer upserts live features
    stream_source: str = "file"
    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_topic: str = "ad-events"
    kafka_consumer_group: str = "ad-feature-consumer"
    kafka_auto_offset_reset: str = "earliest"

    # data might arrive late to the data warehouse
    late_arrival_rate: float = 0.12
    late_delay_min_max: tuple[int, int] = (2, 45)

    # schema change
    schema_change_after_days: int = 20

    # data quality
    missing_value_rate : float = 0.05
    inconsistent_format_rate: float = 0.03
    duplicate_rate_stream: float = 0.015
    duplicate_rate_offline: float = 0.02


    # drift
    drift_enabled: bool = True
    drift_start_after_days: int = 45
    drift_mode: str = "gradual"

    # drift in click-through rate (CTR)
    drift_ctr_decay: bool = True
    ctr_decay_target_ratio: float = 0.65

    drift_category_shift: bool = True
    category_shift: dict[str, float] = field(default_factory=dict)

    drift_new_device: bool = True
    new_device_type: str = "smart_tv"
    new_device_target_share: float = 0.1

    # ClickHouse feature store
    clickhouse_enabled: bool = False
    clickhouse_host: str = "localhost"
    clickhouse_port: int = 8123
    clickhouse_user: str = "default"
    clickhouse_password: str = ""
    clickhouse_database: str = "ad_features"

    # DataHub lineage
    datahub_enabled: bool = False
    datahub_gms_url: str = "http://localhost:8080"
    datahub_env: str = "PROD"
    datahub_token: str = ""
    datahub_fail_open: bool = True

    # Gold layer engine: "pandas" (default) or "spark"
    gold_engine: str = "pandas"
    spark_master: str = "local[*]"
    spark_app_name: str = "ad_recommendation_gold"

    @property
    def end_date(self) -> dt.date:
        return self.reference_date - dt.timedelta(days=1)

    @property
    def stream_day(self) -> dt.date:
        return self.end_date + dt.timedelta(days=1)

    @property
    def start_date(self):
        return self.end_date - dt.timedelta(days=self.days_history - 1)

    @property
    def drift_start_date(self) -> dt.date:
        return self.start_date + dt.timedelta(days=self.drift_start_after_days)

    @property
    def schema_change_date(self) -> dt.date:
        return self.start_date + dt.timedelta(days=self.schema_change_after_days)

    @classmethod
    def load(cls, path: str | Path) -> "GeneratorConfig":
        raw = yaml.safe_load(Path(path).read_text())
        ref = raw.get("reference_date")
        cur_late_delay_min_max = _as_int_pair(raw.get("late_delay_min_max"), (2, 45) )
        ch = raw.get("clickhouse") or {}
        dh = raw.get("datahub") or {}
        spark = raw.get("spark") or {}
        kafka = raw.get("kafka") or {}
        return cls(
            raw=raw,
            random_seed=raw.get("random_seed", 42),
            output_dir=raw.get("output_dir", "data"),
            timezone=raw.get("timezone", "UTC"),
            n_users=raw.get("n_users", 50),
            n_ads=raw.get("n_ads", 800),
            days_history=raw.get("days_history", 60),
            offline_interactions_per_day=raw.get("offline_interactions_per_day", 40000),
            reference_date=_parse_date(ref) if ref else dt.date.today(),
            ad_popularity_zipf_s=raw.get("ad_popularity_zipf_s", 1.25),
            geo_skew_top_countries=_geo_skew_top_countries(raw),
            geo_skew_ratio=raw.get("geo_skew_ratio", 0.55),
            category_skew_ratio=raw.get("category_skew_ratio", 0.6),
            user_activity_zipf_s= raw.get("user_activity_zipf_s", 1.10),
            base_ctr=raw.get("base_ctr", 0.04),
            base_cvr=raw.get("base_cvr", 0.08),
            ctr_position_decay=raw.get("ctr_position_decay", 0.85),
            base_events_per_min=raw.get("base_events_per_min", 120),  # number of events/min
            burst_multiplier=raw.get("burst_multiplier", 25),
            burst_windows=[_parse_window(w) for w in raw.get("burst_windows", [])],
            stream_start_time=dt.datetime.strptime(raw.get("stream_start_time", "11:50"), "%H:%M").time(),
            stream_minutes=raw.get("stream_minutes", 120),
            stream_feature_window_in_minutes=raw.get("stream_feature_window_in_minutes", 60),
            stream_source=str(raw.get("stream_source", "file")).lower(),
            # Env override lets containers (e.g. Airflow) reach the host broker
            # via host.docker.internal without editing the shared YAML.
            kafka_bootstrap_servers=os.environ.get(
                "AD_REC_KAFKA_BOOTSTRAP_SERVERS",
                kafka.get("bootstrap_servers", "localhost:9092"),
            ),
            kafka_topic=kafka.get("topic", "ad-events"),
            kafka_consumer_group=kafka.get("consumer_group", "ad-feature-consumer"),
            kafka_auto_offset_reset=kafka.get("auto_offset_reset", "earliest"),

            late_arrival_rate=raw.get("late_arrival_rate", 0.12),
            late_delay_min_max = cur_late_delay_min_max,

            missing_value_rate = raw.get("missing_value_rate", 0.05),
            inconsistent_format_rate = raw.get("inconsistent_format_rate", 0.03),
            duplicate_rate_stream = raw.get("duplicate_rate_stream", 0.015),
            duplicate_rate_offline = raw.get("duplicate_rate_offline", 0.02),
            schema_change_after_days = raw.get("schema_change_after_days", 20),

            drift_enabled=raw.get("drift_enabled", True),
            drift_start_after_days=raw.get("drift_start_after_days", 45),
            drift_mode=raw.get("drift_mode", "gradual"),
            drift_ctr_decay=raw.get("drift_ctr_decay", True),
            drift_category_shift=raw.get("drift_category_shift", True),
            drift_new_device=raw.get("drift_new_device", True),

            ctr_decay_target_ratio=raw.get("ctr_decay_target_ratio", 0.65),
            category_shift=dict(raw.get("category_shift", {})),
            new_device_type = raw.get("new_device_type", "smart_tv"),
            new_device_target_share=raw.get("new_device_target_share", 0.1),
            clickhouse_enabled=ch.get("enabled", False),
            # Env overrides so containers can target host.docker.internal.
            clickhouse_host=os.environ.get("AD_REC_CLICKHOUSE_HOST", ch.get("host", "localhost")),
            clickhouse_port=int(os.environ.get("AD_REC_CLICKHOUSE_PORT", ch.get("port", 8123))),
            clickhouse_user=ch.get("user", "default"),
            clickhouse_password=ch.get("password", ""),
            clickhouse_database=ch.get("database", "ad_features"),
            datahub_enabled=dh.get("enabled", False),
            datahub_gms_url=os.environ.get(
                "AD_REC_DATAHUB_GMS_URL", dh.get("gms_url", "http://localhost:8080")
            ),
            datahub_env=dh.get("env", "PROD"),
            datahub_token=dh.get("token", ""),
            datahub_fail_open=dh.get("fail_open", True),
            gold_engine=str(raw.get("gold_engine", spark.get("gold_engine", "pandas"))).lower(),
            spark_master=spark.get("master", "local[*]"),
            spark_app_name=spark.get("app_name", "ad_recommendation_gold"),
        )

    def output_path(self, *parts: str) -> Path:
        return Path(self.output_dir).joinpath(*parts)


def _as_int_pair(value: Any, default: tuple[int, int]) -> tuple[int, int]:
    if value is None:
        return default
    a, b = value[0], value[1]
    return (int(a), int(b))


