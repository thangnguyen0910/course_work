import shutil

from src.config import GeneratorConfig
from pathlib import Path

from .interactions import (InterationSimulator, add_duplicates)
from .users import generate_users
from .ads import generate_ads
from .quality import write_quality_report
import numpy as np
import datetime as dt
import pandas as pd
import json

def generate_all(config_path: str, fresh: bool = True) -> dict:
    cfg = GeneratorConfig.load(config_path)
    rng = np.random.default_rng(cfg.random_seed)
    out = Path(cfg.output_dir)
    if fresh and out.exists():
        shutil.rmtree(out)


    # Generate users and ads
    users = generate_users(cfg, rng)
    ads, popularity = generate_ads(cfg, rng)

    raw_folder = out / "raw"
    (raw_folder / "user_profile").mkdir(parents=True, exist_ok=True)
    (raw_folder / "ad_content").mkdir(parents=True, exist_ok=True)
    users.to_parquet(raw_folder / "user_profile" / "user_profile.parquet", index=False)
    ads.to_parquet(raw_folder / "ad_content" / "ad_content.parquet", index=False)

    interactions_simulator = InterationSimulator(cfg, rng, users, ads, popularity)


    # Generate offline data, partitioned by event dates
    offline_partitions = []
    interaction_root = raw_folder / "user_ad_interactions"
    interaction_root.mkdir(parents=True, exist_ok=True)

    for d in range (cfg.days_history):
        cur_day = cfg.start_date + dt.timedelta(days=d)
        day_df = interactions_simulator.simulate_interactions_per_day(
            day = cur_day,
            num_interactions = cfg.offline_interactions_per_day)

        day_df = add_duplicates(day_df, cfg.duplicate_rate_offline, rng)

        part_dir = interaction_root / f"event_date={cur_day.isoformat()}"
        part_dir.mkdir(parents=True, exist_ok=True)

        day_df.to_parquet(part_dir / "part.parquet", index=False)
        offline_partitions.append(day_df)

    offline = pd.concat(offline_partitions, ignore_index=True)

    ## Generate live streaming data
    stream_day = cfg.end_date + dt.timedelta(days=1)
    stream_start = dt.datetime.combine(stream_day, cfg.stream_start_time)
    start_offset_min = stream_start.hour * 60 + stream_start.minute
    minute_offsets = []

    for minute in range (cfg.stream_minutes):
        clock = (stream_start + dt.timedelta(minutes=minute)).time()
        mult = _burst_multiplier_for(clock, cfg)
        n_min = rng.poisson(cfg.base_events_per_min * mult)
        minute_offsets.extend([start_offset_min + minute] * int(n_min))

    minute_offsets = np.array(minute_offsets, dtype=float)

    stream_df = interactions_simulator.simulate_interactions_per_day(
        stream_day, len(minute_offsets), minute_offsets=minute_offsets
    )
    stream_df = add_duplicates(stream_df, cfg.duplicate_rate_stream, rng)

    stream_root = out / "stream" / "user_ad_interactions"
    stream_root.mkdir(parents=True, exist_ok=True)
    write_stream_jsonl(stream_df, stream_root, stream_day)

    summary = write_quality_report(cfg, offline, stream_df)
    return summary

def write_stream_jsonl(df: pd.DataFrame, root: Path, day: dt.date) -> None:
    if df.empty:
        return
    df["_minute"] = pd.to_datetime(df["event_timestamp"]).dt.strftime("%H%M")
    for minute, chunk in df.groupby("_minute"):
        path = root / f"events_{day.isoformat()}_{minute}.jsonl"
        records = chunk.drop(columns="_minute").to_dict(orient="records")
        with path.open("w") as fh:
            for rec in records:
                fh.write(json.dumps(rec, default=_json_default) + "\n")

def _burst_multiplier_for(clock: dt.time, cfg: GeneratorConfig) -> float:
    for start, end in cfg.burst_windows:
        if start <= clock <= end:
            return cfg.burst_multiplier

    return 1.0
def _json_default(value):
    if isinstance(value, (dt.datetime, pd.Timestamp)):
        return pd.Timestamp(value).isoformat()
    if isinstance(value,(np.integer,)):
        return int(value)
    if isinstance(value, (np.floating,)):
        return float(value)

    if value is None or (isinstance(value, float) and np.isnan(value)):
        return None

    return str(value)

