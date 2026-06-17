from __future__ import annotations
from src.config import GeneratorConfig
from src.features.common import (
    add_time_features,
    impression_click_labels,
    safe_ctr,
)
from src.features.raw_loaders import load_raw_stream_events
from src.storage.lakehouse import RunLogger, read_table, write_table, check_unique
from src.storage.schema import declared_columns
from src.transformation.gold import check_schema_contract

import time
import pandas as pd

_DISTINCT_NAMES = {
    "ad_id": "distinct_ads",
    "user_id": "distinct_users",
    "session_id": "distinct_sessions",
}


def _rolling_entity_features(
    events: pd.DataFrame,
    entity_col: str,
    distinct_col: str | None,
    window_minutes: int,
) -> pd.DataFrame:
    if events.empty:
        return pd.DataFrame()

    events = events.sort_values("event_timestamp").copy()

    window = pd.Timedelta(minutes=window_minutes)
    min_ts = events["event_timestamp"].min().ceil("min")
    max_ts = events["event_timestamp"].max().ceil("min")
    window_ends = pd.date_range(start=min_ts, end=max_ts, freq="1min")

    snapshots: list[pd.DataFrame] = []
    for window_end in window_ends:
        window_start = window_end - window
        w = events[
            (events["event_timestamp"] > window_start) & (events["event_timestamp"] <= window_end)
        ]
        if w.empty:
            continue

        impressions = w[w["event_type"] == "impression"]
        clicks = w[w["event_type"] == "click"]
        conversions = w[w["event_type"] == "conversion"]

        imp = impressions.groupby(entity_col).size().rename("impressions")
        clk = clicks.groupby(entity_col).size().rename("clicks")
        conv = conversions.groupby(entity_col).size().rename("conversions")

        snap = pd.concat([imp, clk, conv], axis=1).fillna(0).astype(int).reset_index()
        snap["ctr"] = safe_ctr(snap["clicks"], snap["impressions"])

        if distinct_col:
            distinct_name = _DISTINCT_NAMES[distinct_col]
            snap[distinct_name] = (
                w.groupby(entity_col)[distinct_col]
                .nunique()
                .reindex(snap[entity_col])
                .fillna(0)
                .astype(int)
                .values
            )

        dwell = impressions.groupby(entity_col)["dwell_time_ms"].mean()
        snap["avg_dwell_ms"] = (
            dwell.reindex(snap[entity_col]).fillna(0.0).astype("float64").round(2).values
        )

        snap["window_end_ts"] = window_end
        snap["window_minutes"] = window_minutes
        snap["event_date"] = window_end.date().isoformat()
        snapshots.append(snap)

    if not snapshots:
        return pd.DataFrame()

    return pd.concat(snapshots, ignore_index=True)


def _asof_join_stream_features(
    impressions: pd.DataFrame,
    stream_feat: pd.DataFrame,
    entity_col: str,
    prefix: str,
) -> pd.DataFrame:
    if stream_feat.empty:
        impressions[f"{prefix}impressions"] = 0
        impressions[f"{prefix}clicks"] = 0
        impressions[f"{prefix}ctr"] = 0.0
        return impressions

    feat = stream_feat.sort_values("window_end_ts").rename(
        columns={
            "impressions": f"{prefix}impressions",
            "clicks": f"{prefix}clicks",
            "ctr": f"{prefix}ctr",
        }
    )
    joined = pd.merge_asof(
        impressions.sort_values("event_timestamp"),
        feat[[entity_col, "window_end_ts", f"{prefix}impressions", f"{prefix}clicks", f"{prefix}ctr"]],
        left_on="event_timestamp",
        right_on="window_end_ts",
        by=entity_col,
        direction="backward",
    )
    for col in [f"{prefix}impressions", f"{prefix}clicks"]:
        joined[col] = joined[col].fillna(0).astype(int)
    joined[f"{prefix}ctr"] = joined[f"{prefix}ctr"].fillna(0.0)
    return joined.drop(columns=["window_end_ts"], errors="ignore")


def _build_stream_impression_enriched(
    stream_events: pd.DataFrame,
    user_stream: pd.DataFrame,
    ad_stream: pd.DataFrame,
    user_offline: pd.DataFrame,
    ad_offline: pd.DataFrame,
) -> pd.DataFrame:
    impressions = stream_events[stream_events["event_type"] == "impression"].copy()
    impressions = add_time_features(impressions)
    impressions["label"] = impression_click_labels(impressions, stream_events)

    user_cols = {
        "impressions_7d": "user_impressions_7d",
        "clicks_7d": "user_clicks_7d",
        "ctr_7d": "user_ctr_7d",
    }
    ad_cols = {
        "impressions_7d": "ad_impressions_7d",
        "clicks_7d": "ad_clicks_7d",
        "ctr_7d": "ad_ctr_7d",
    }

    enriched = impressions.merge(
        user_offline[["user_id", *user_cols.keys()]].rename(columns=user_cols),
        on="user_id",
        how="left",
    )
    enriched = enriched.merge(
        ad_offline[["ad_id", *ad_cols.keys()]].rename(columns=ad_cols),
        on="ad_id",
        how="left",
    )

    for col in list(user_cols.values()) + list(ad_cols.values()):
        if col.endswith("_ctr_7d"):
            enriched[col] = enriched[col].fillna(0.0)
        else:
            enriched[col] = enriched[col].fillna(0).astype(int)

    enriched = _asof_join_stream_features(enriched, user_stream, "user_id", "stream_user_")
    enriched = _asof_join_stream_features(enriched, ad_stream, "ad_id", "stream_ad_")

    return enriched[[
        "interaction_id", "user_id", "ad_id", "event_timestamp", "event_date",
        "slot_position", "device_type", "country", "context_category", "placement",
        "hour_of_day",
        "user_impressions_7d", "user_clicks_7d", "user_ctr_7d",
        "ad_impressions_7d", "ad_clicks_7d", "ad_ctr_7d",
        "stream_user_impressions", "stream_user_clicks", "stream_user_ctr",
        "stream_ad_impressions", "stream_ad_clicks", "stream_ad_ctr",
        "label",
    ]]


def run_streaming_features(cfg: GeneratorConfig, logger: RunLogger) -> dict:
    started = time.time()
    out = cfg.output_dir
    window_minutes = cfg.stream_feature_window_in_minutes

    stream_events = load_raw_stream_events(cfg)
    if not stream_events.empty:
        stream_events["dwell_time_ms"] = stream_events["dwell_time_ms"].fillna(0.0).astype("float64")

    user_stream = _rolling_entity_features(stream_events, "user_id", "ad_id", window_minutes)
    if not user_stream.empty:
        session_snaps = _rolling_entity_features(
            stream_events, "user_id", "session_id", window_minutes
        )
        user_stream = user_stream.merge(
            session_snaps[["user_id", "window_end_ts", "distinct_sessions"]],
            on=["user_id", "window_end_ts"],
            how="left",
        )
        user_stream["distinct_sessions"] = user_stream["distinct_sessions"].fillna(0).astype(int)

    ad_stream = _rolling_entity_features(stream_events, "ad_id", "user_id", window_minutes)

    user_offline = read_table(out, "gold", "feat_user_offline")
    ad_offline = read_table(out, "gold", "feat_ad_offline")

    enriched = _build_stream_impression_enriched(
        stream_events, user_stream, ad_stream, user_offline, ad_offline
    )

    checks: list[dict] = []
    if not user_stream.empty:
        checks.extend([
            check_unique(
                user_stream, ["user_id", "window_end_ts"], "feat_stream_user_online", blocking=False
            ),
            check_schema_contract(
                user_stream, "gold.feat_stream_user_online",
                declared_columns("gold.feat_stream_user_online"),
            ),
        ])
        write_table(
            user_stream, out, "gold", "feat_stream_user_online", partition_cols=["event_date"]
        )

    if not ad_stream.empty:
        checks.extend([
            check_unique(
                ad_stream, ["ad_id", "window_end_ts"], "feat_stream_ad_online", blocking=False
            ),
            check_schema_contract(
                ad_stream, "gold.feat_stream_ad_online",
                declared_columns("gold.feat_stream_ad_online"),
            ),
        ])
        write_table(
            ad_stream, out, "gold", "feat_stream_ad_online", partition_cols=["event_date"]
        )

    if not enriched.empty:
        checks.extend([
            check_unique(enriched, ["interaction_id"], "feat_stream_impression_enriched"),
            check_schema_contract(
                enriched, "gold.feat_stream_impression_enriched",
                declared_columns("gold.feat_stream_impression_enriched"),
            ),
        ])
        write_table(
            enriched, out, "gold", "feat_stream_impression_enriched", partition_cols=["event_date"]
        )

    logger.record(
        job="features_streaming",
        table="feat_stream_user_online,feat_stream_ad_online,feat_stream_impression_enriched",
        status="success",
        input_rows_count=len(stream_events),
        output_rows_count=len(user_stream) + len(ad_stream) + len(enriched),
        started=started,
    )

    return {
        "stream_event_rows": len(stream_events),
        "stream_user_feat_rows": len(user_stream),
        "stream_ad_feat_rows": len(ad_stream),
        "stream_enriched_rows": len(enriched),
        "stream_positive_rate": round(float(enriched["label"].mean()), 4) if len(enriched) else 0.0,
        "window_minutes": window_minutes,
        "checks": checks,
    }
