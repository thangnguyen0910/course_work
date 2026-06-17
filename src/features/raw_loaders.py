from __future__ import annotations
from pathlib import Path
from src.config import GeneratorConfig
from src.features.common import event_dates
from src.ingestion.generator.common import DEVICE_ALIASES, DEVICE_TYPES

import numpy as np
import pandas as pd

_ALIAS_TO_STANDARD = {
    alias.lower(): device_type_standard
    for device_type_standard, aliases in DEVICE_ALIASES.items()
    for alias in aliases
}


def _standardize_device(value, valid_new: str) -> str:
    if value is None or (isinstance(value, float) and np.isnan(value)):
        return "unknown"

    raw = str(value).strip().lower()
    if raw == valid_new.lower():
        return valid_new

    return _ALIAS_TO_STANDARD.get(raw, raw if raw in DEVICE_TYPES else "unknown")


def _dedup_latest(df: pd.DataFrame, keys: list[str], order_col: str) -> pd.DataFrame:
    return df.sort_values(order_col).drop_duplicates(subset=keys, keep="last").reset_index(drop=True)


def clean_interaction_events(events: pd.DataFrame, cfg: GeneratorConfig) -> pd.DataFrame:
    events = events.copy()
    events["event_timestamp"] = pd.to_datetime(events["event_timestamp"])
    events["created_ts"] = pd.to_datetime(events["created_ts"])

    events = _dedup_latest(events, ["interaction_id"], "created_ts")
    events["device_type"] = events["device_type"].map(
        lambda v: _standardize_device(v, cfg.new_device_type)
    )
    events["context_category"] = events["context_category"].fillna("unknown")
    events["slot_position"] = events["slot_position"].fillna(-1).astype(int)
    events["placement"] = events["placement"].fillna("unknown")
    events["creative_variant"] = events["creative_variant"].fillna("unknown")
    events["dwell_time_ms"] = events["dwell_time_ms"].astype("float64")
    events["event_date"] = events["event_timestamp"].dt.date.astype(str)
    return events


def load_raw_offline_events(cfg: GeneratorConfig) -> pd.DataFrame:
    path = Path(cfg.output_dir) / "raw" / "user_ad_interactions"
    if not path.exists():
        return pd.DataFrame()

    events = pd.read_parquet(path)
    if events.empty:
        return events

    events = clean_interaction_events(events, cfg)
    return events[event_dates(events) <= cfg.end_date].copy()


def load_raw_stream_events(cfg: GeneratorConfig) -> pd.DataFrame:
    stream_dir = Path(cfg.output_dir) / "stream" / "user_ad_interactions"
    files = sorted(stream_dir.glob("*.jsonl"))
    if not files:
        return pd.DataFrame()

    frames = [pd.read_json(f, lines=True) for f in files]
    events = pd.concat(frames, ignore_index=True)
    return clean_interaction_events(events, cfg)
