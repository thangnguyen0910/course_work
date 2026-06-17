from __future__ import annotations

import datetime as dt

import numpy as np
import pandas as pd


def event_dates(events: pd.DataFrame) -> pd.Series:
    return pd.to_datetime(events["event_date"]).dt.date


def filter_by_date_range(
    events: pd.DataFrame,
    start: dt.date,
    end: dt.date,
) -> pd.DataFrame:
    dates = event_dates(events)
    return events[(dates >= start) & (dates <= end)].copy()


def safe_ctr(clicks: pd.Series, impressions: pd.Series) -> pd.Series:
    return (clicks / impressions.replace(0, np.nan)).astype("float64").fillna(0.0).round(4)


def aggregate_entity_activity(
    events: pd.DataFrame,
    entity_col: str,
    as_of_date: dt.date,
    lookback_days: int,
) -> pd.DataFrame:
    start = as_of_date - dt.timedelta(days=lookback_days - 1)
    window = filter_by_date_range(events, start, as_of_date)
    if window.empty:
        return pd.DataFrame(columns=[entity_col, "impressions", "clicks", "conversions"])

    impressions = window[window["event_type"] == "impression"]
    clicks = window[window["event_type"] == "click"]
    conversions = window[window["event_type"] == "conversion"]

    imp = impressions.groupby(entity_col).size().rename("impressions")
    clk = clicks.groupby(entity_col).size().rename("clicks")
    conv = conversions.groupby(entity_col).size().rename("conversions")

    out = pd.concat([imp, clk, conv], axis=1).fillna(0).astype(int).reset_index()
    out["ctr"] = safe_ctr(out["clicks"], out["impressions"])
    return out


def aggregate_entity_distinct(
    events: pd.DataFrame,
    entity_col: str,
    distinct_col: str,
    as_of_date: dt.date,
    lookback_days: int,
) -> pd.DataFrame:
    start = as_of_date - dt.timedelta(days=lookback_days - 1)
    window = filter_by_date_range(events, start, as_of_date)
    if window.empty:
        return pd.DataFrame(columns=[entity_col, f"distinct_{distinct_col}"])

    col_name = f"distinct_{distinct_col}"
    out = (
        window.groupby(entity_col)[distinct_col]
        .nunique()
        .rename(col_name)
        .reset_index()
    )
    return out


def impression_click_labels(impressions: pd.DataFrame, all_events: pd.DataFrame) -> pd.Series:
    """Label the impression that directly precedes each click (same user+ad, within 30 min)."""
    clicks = (
        all_events[all_events["event_type"] == "click"][["user_id", "ad_id", "event_timestamp"]]
        .drop_duplicates()
        .sort_values("event_timestamp")
    )
    if clicks.empty:
        return pd.Series(0, index=impressions.index, dtype=int)

    imps = impressions[["interaction_id", "user_id", "ad_id", "event_timestamp"]].sort_values(
        "event_timestamp"
    )
    matched = pd.merge_asof(
        clicks,
        imps,
        on="event_timestamp",
        by=["user_id", "ad_id"],
        direction="backward",
        tolerance=pd.Timedelta(minutes=30),
    )
    positive_ids = matched["interaction_id"].dropna().unique()
    return impressions["interaction_id"].isin(positive_ids).astype(int)


def add_time_features(df: pd.DataFrame) -> pd.DataFrame:
    ts = pd.to_datetime(df["event_timestamp"])
    out = df.copy()
    out["hour_of_day"] = ts.dt.hour
    out["day_of_week"] = ts.dt.day_name()
    return out
