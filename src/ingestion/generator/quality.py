from pathlib import Path
from src.config import GeneratorConfig

import pandas as pd

def _skew_metrics(cfg: GeneratorConfig, impression_df: pd.DataFrame) -> dict:
    top_geo_share = impression_df["country"].isin(cfg.geo_skew_top_countries).mean()
    cat_counts = impression_df["context_category"].value_counts(normalize=True)
    top3_cat_share = cat_counts.head(3).sum()
    ad_impression_counts = impression_df["ad_id"].value_counts()
    top1pct_n = max(int(len(ad_impression_counts) * 0.01), 1)
    top1pct_ad_sahre = ad_impression_counts.head(top1pct_n).sum() / len(impression_df)

    return {
        "top_geo_share": round(float(top_geo_share), 3),
        "top3_category_share": round(float(top3_cat_share), 3),
        "top1pct_ads_impression_share": round(float(top1pct_ad_sahre), 3),
    }

def _cardinality(offline_df: pd.DataFrame) -> dict:
    return {
        "distinct_users": offline_df["user_id"].nunique(),
        "distinct_ads": offline_df["ad_id"].nunique(),
        "distinct_interactions": offline_df["interaction_id"].nunique(),
        "total_rows_offline": len(offline_df),
    }

def _schema_evolution_metrics(cfg: GeneratorConfig, offline_df: pd.DataFrame) -> dict:
    before = offline_df[offline_df["event_date"] < cfg.schema_change_date]
    after = offline_df[offline_df["event_date"] >= cfg.schema_change_date]

    null_before = before["placement"].isna().mean() if len(before) else float("nan")
    null_after = after["placement"].isna().mean() if len(after) else float("nan")

    return {
        "placement_null_rate_before_change": round(float(null_before), 3),
        "placement_null_rate_after_change": round(float(null_after), 3),
    }

def _duplicate_metrics(offline_df: pd.DataFrame, stream_df: pd.DataFrame) -> dict:
    duplicate_offline = 1 - offline_df["interaction_id"].nunique() / len(offline_df)
    duplicate_stream = 1 - stream_df["interaction_id"].nunique() / len(stream_df) if len(stream_df) else 0.0

    return {
        "offline_duplicate": round(float(duplicate_offline), 3),
        "stream_duplicate": round(float(duplicate_stream), 3),
    }

def _funnel_metrics(impression_df: pd.DataFrame, click_df: pd.DataFrame, conversion_df: pd.DataFrame) -> dict:
    ctr = len(click_df) / len(impression_df) if len(impression_df) else 0.0
    cvr = len(conversion_df) / len(click_df) if len(click_df) else 0.0

    return {
        "ctr": round(ctr, 3),
        "cvr": round(cvr, 3),
    }

def _streaming_metrics(stream_df: pd.DataFrame) -> dict:
    late_share = float("nan")
    peak_per_min = median_per_min = float("nan")

    if len(stream_df):
        late_share = (
            pd.to_datetime(stream_df["created_ts"]) > pd.to_datetime(stream_df["event_timestamp"])
        ).mean()

        per_min = pd.to_datetime(stream_df["event_timestamp"]).dt.floor("min").value_counts()
        peak_per_min = int(per_min.max())
        median_per_min = int(per_min.median())

    return {
        "late_arrival_share": round(float(late_share), 3),
        "events_per_min_median": median_per_min,
        "events_per_min_peak": peak_per_min
    }

def write_quality_report(
    cfg: GeneratorConfig,
    offline: pd.DataFrame,
    stream: pd.DataFrame,
) -> dict:
    reports = Path(cfg.output_dir) / "reports"
    reports.mkdir(parents=True, exist_ok=True)

    offline = offline.copy()
    offline["event_date"] = pd.to_datetime(offline["event_timestamp"]).dt.date
    impression_event = offline[offline["event_type"] == "impression"]
    click_event = offline[offline["event_type"] == "click"]
    conversion_event = offline[offline["event_type"] == "conversion"]

    summary = {
        "skew": _skew_metrics(cfg, impression_event),
        "cardinality": _cardinality(offline),
        "schema_evolution": _schema_evolution_metrics(cfg, offline),
        "duplicates": _duplicate_metrics(offline, stream),
        "funnel": _funnel_metrics(impression_event, click_event, conversion_event),
        "streaming": _streaming_metrics(stream)
    }

    return summary
