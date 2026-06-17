from src.storage.lakehouse import RunLogger, write_table
from pathlib import Path
from src.config import GeneratorConfig

import pandas as pd
import datetime as dt
import time

def _stamp(df: pd.DataFrame, source: str, batch_id: str) -> pd.DataFrame:
    df = df.copy()
    df["ingest_ts"] = pd.Timestamp(dt.datetime.now()).floor("s")
    df["source"] = source
    df["batch_id"] = batch_id
    return df

def run_bronze(cfg: GeneratorConfig, logger: RunLogger) -> None:
    out = cfg.output_dir
    raw = Path(out) / "raw"
    batch_id = dt.datetime.now().strftime("%Y%m%d%H%M%S")

    ## load user and ads profile
    for name, src in [("raw_user_profile", "user_profile"), ("raw_ad_content", "ad_content")]:
        started = time.time()
        df = pd.read_parquet(raw / src)
        bronze = _stamp(df, src, batch_id)
        write_table(
            df=bronze,
            output_dir=out,
            layer="bronze",
            table=name
        )
        logger.record(job="bronze_ingest", table=name, status="success",
                      input_rows_count=len(df), output_rows_count=len(bronze), started=started)

    ## load offline interactions
    started = time.time()
    offline = pd.read_parquet(raw / "user_ad_interactions")
    offline = _stamp(offline, source="offline_batch", batch_id=batch_id)
    offline["event_date"] = pd.to_datetime(offline["event_timestamp"]).dt.date.astype(str)
    write_table(offline, out, "bronze", "raw_user_ad_interactions", partition_cols=["event_date"])
    logger.record(job="bronze_ingest", table="raw_user_ad_interactions", status="success",
                  input_rows_count=len(offline), output_rows_count=len(offline), started=started)


    ## load streaming interaction
    started = time.time()
    stream_dir = Path(out) / "stream" / "user_ad_interactions"
    files = sorted(stream_dir.glob("*.jsonl"))
    frames = [pd.read_json(f, lines=True) for f in files] if files else []
    stream = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
    if not stream.empty:
        stream = _stamp(stream, source="stream", batch_id=batch_id)
        stream["event_date"] = pd.to_datetime(stream["event_timestamp"]).dt.date.astype(str)
        write_table(stream, out, "bronze", "raw_stream_interactions", partition_cols=["event_date"])
    logger.record(job="bronze_ingest", table="raw_stream_interactions", status="success",
                  input_rows_count=len(stream), output_rows_count=len(stream), started=started)



