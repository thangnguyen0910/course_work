from src.storage.lakehouse import (
    write_table,
    read_table,
    check_unique,
    check_in_set,
    check_not_null,
    check_schema_contract,
    check_range
)
from src.ingestion.generator.common import (
    EVENT_TYPES,
    DEVICE_TYPES, DEVICE_ALIASES
)
from src.config import GeneratorConfig
from src.storage.lakehouse import RunLogger, DataQualityError
from src.storage.schema import declared_columns
from typing import Optional

import time
import pandas as pd
import numpy as np

INTERACTIONS_COLS = [
    "interaction_id", "event_timestamp", "user_id", "ad_id", "event_type",
    "session_id", "device_type", "country", "context_category", "slot_position",
    "bid_price", "cost", "created_ts", "placement", "dwell_time_ms", "creative_variant"
]

_ALIAS_TO_STANDARD = {
    alias.lower(): device_type_standard for device_type_standard, aliases in DEVICE_ALIASES.items() for alias in aliases
}


def _silver_user_profile(out: str, logger: RunLogger) -> tuple[pd.DataFrame, list[dict]]:
    started = time.time()
    users = read_table(out,"bronze", "raw_user_profile")
    users = _dedup_latest(users, ["user_id"], "created_ts")
    checks = [
        check_unique(users, ['user_id'], "stg_user_profile"),
        check_not_null(users, ["user_id", "country"], "stg_user_profile"),
        check_schema_contract(users, "silver.stg_user_profile",
                              declared_columns("silver.stg_user_profile")),
    ]

    write_table(users, out, "silver", "stg_user_profile")
    logger.record(job="silver", table="stg_user_profile", status="success",
                  input_rows_count=len(users), output_rows_count=len(users), started=started)
    return users, checks

def _silver_ad_content(out: str, logger: RunLogger) -> tuple[pd.DataFrame, list[dict]]:
    started = time.time()
    ads = read_table(out, "bronze", "raw_ad_content")
    ads = _dedup_latest(ads, ["ad_id"], "created_ts")

    for col, default in [("target_age_bucket", "all"), ("target_gender", "all")]:
        ads[col] = ads[col].fillna(default)

    checks = [
        check_unique(ads, ['ad_id'], 'stg_ad_content'),
        check_schema_contract(ads, "silver.stg_ad_content", declared_columns("silver.stg_ad_content")),
    ]
    write_table(ads, out, "silver", "stg_ad_content")
    logger.record(job="silver", table="stg_ad_content", status="success",
                  input_rows_count=len(ads), output_rows_count=len(ads), started=started)
    return ads, checks

def _unify_interaction_sources(out: str) -> pd.DataFrame:
    offline = read_table(out, "bronze", "raw_user_ad_interactions")
    try:
        stream = read_table(out, "bronze", "raw_stream_interactions")
    except FileNotFoundError:
        stream = pd.DataFrame()

    parts = [offline] + ([stream] if not stream.empty else [])
    return pd.concat(
        [p.reindex(columns=INTERACTIONS_COLS) for p in parts], ignore_index=True
    )

def _standardize_device(value: str, valid_new: str) -> str:
    if value is None or (isinstance(value, float)) and np.isnan(value):
        return "unknown"

    raw = str(value).strip().lower()
    if raw == valid_new.lower():
        return valid_new

    return _ALIAS_TO_STANDARD.get(raw, raw if raw in DEVICE_TYPES else "unknown")

def _clean_interactions(events: pd.DataFrame, cfg: GeneratorConfig) -> pd.DataFrame:
    events["event_timestamp"] = pd.to_datetime(events["event_timestamp"])
    events["created_ts"] = pd.to_datetime(events["created_ts"])

    events = _dedup_latest(events, ["interaction_id"], "created_ts")
    events["device_type"] = events["device_type"].map(
        lambda v: _standardize_device(v, cfg.new_device_type)
    )

    events["context_category"] = events["context_category"].fillna("unknown")
    events["slot_position"] = events["slot_position"].fillna(-1).astype(int)

    # schema-evolution backfill
    events["placement"] = events["placement"].fillna("unknown")
    events["creative_variant"] = events["creative_variant"].fillna("unknown")
    events["dwell_time_ms"] = events["dwell_time_ms"].astype("float64")

    #events["event_date"] = events["event_timestamp"].dt.date.astype(str)
    events["event_date"] = events["event_timestamp"].dt.date
    events["event_date"] = events["event_date"].astype(str)

    events["event_hour"] = events["event_timestamp"].dt.floor("h")
    events["is_late"] = events["created_ts"] > events["event_timestamp"]
    return events

def _silver_interactions(cfg: GeneratorConfig, out: str, logger: RunLogger) -> tuple[pd.DataFrame, list[dict]]:
    started = time.time()
    events = _unify_interaction_sources(out)
    input_rows_count = len(events)
    events = _clean_interactions(events, cfg)

    table_name = "stg_user_ad_interactions"
    device_domain = [*DEVICE_TYPES, cfg.new_device_type, "unknown"]

    checks = [
        check_unique(events, ["interaction_id"], table_name),
        check_not_null(events, ["interaction_id", "user_id", "ad_id", "event_type"], table_name),
        check_in_set(events, "event_type", EVENT_TYPES, table_name),
        check_in_set(events, "device_type", device_domain, table_name),
        check_range(events, "slot_position", table_name, low = -1, high = 4),
        check_range(events, "bid_price", table_name, low=0),
        check_range(events, "cost", table_name, low=0),
        check_schema_contract(events, f"silver.{table_name}", declared_columns(f"silver.{table_name}")),
    ]

    write_table(events, out, "silver", table_name, partition_cols=["event_date"])
    logger.record(job="silver", table=table_name, status="success",
                  input_rows_count=input_rows_count,output_rows_count=len(events),started=started
                  )

    return events, checks

def _dedup_latest(df: pd.DataFrame, key: list[str], order_col: str) -> pd.DataFrame:
    return df.sort_values(order_col).drop_duplicates(subset=key, keep="last").reset_index(drop=True)


def run_silver(cfg: GeneratorConfig, logger: RunLogger) -> dict:
    out = cfg.output_dir
    checks: list[dict] = []

    _, user_checks = _silver_user_profile(out, logger)
    _, ad_checks = _silver_ad_content(out, logger)
    events, event_checks = _silver_interactions(cfg, out, logger)

    checks.extend(user_checks + ad_checks + event_checks)
    return {"checks": checks, "rows": len(events)}
