from __future__ import annotations
from src.config import GeneratorConfig
from src.features.common import (
    aggregate_entity_activity,
    aggregate_entity_distinct,
    add_time_features,
    impression_click_labels,
)
from src.features.raw_loaders import load_raw_offline_events
from src.storage.lakehouse import RunLogger, write_table, check_unique, DataQualityError
from src.storage.schema import declared_columns
from src.transformation.gold import check_schema_contract

import time
import pandas as pd

def _build_user_offline_features(
    events: pd.DataFrame,
    as_of_date,
) -> pd.DataFrame:
    act_7 = aggregate_entity_activity(events, "user_id", as_of_date, 7)
    act_30 = aggregate_entity_activity(events, "user_id", as_of_date, 30)
    ads_7 = aggregate_entity_distinct(events, "user_id", "ad_id", as_of_date, 7)
    ads_30 = aggregate_entity_distinct(events, "user_id", "ad_id", as_of_date, 30)

    feat = act_7.rename(
        columns={
            "impressions": "impressions_7d",
            "clicks": "clicks_7d",
            "conversions": "conversions_7d",
            "ctr": "ctr_7d",
        }
    )
    feat = feat.merge(
        act_30.rename(
            columns={
                "impressions": "impressions_30d",
                "clicks": "clicks_30d",
                "conversions": "conversions_30d",
                "ctr": "ctr_30d",
            }
        )[["user_id", "impressions_30d", "clicks_30d", "conversions_30d", "ctr_30d"]],
        on="user_id",
        how="outer",
    )
    feat = feat.merge(
        ads_7.rename(columns={"distinct_ad_id": "distinct_ads_7d"}),
        on="user_id",
        how="left",
    )
    feat = feat.merge(
        ads_30.rename(columns={"distinct_ad_id": "distinct_ads_30d"}),
        on="user_id",
        how="left",
    )
    feat["as_of_date"] = as_of_date.isoformat()
    for col in feat.columns:
        if col.startswith(("impressions_", "clicks_", "conversions_", "distinct_ads_")):
            feat[col] = feat[col].fillna(0).astype(int)
        if col.startswith("ctr_"):
            feat[col] = feat[col].fillna(0.0)
    return feat


def _build_ad_offline_features(
    events: pd.DataFrame,
    as_of_date,
) -> pd.DataFrame:
    act_7 = aggregate_entity_activity(events, "ad_id", as_of_date, 7)
    act_30 = aggregate_entity_activity(events, "ad_id", as_of_date, 30)
    users_7 = aggregate_entity_distinct(events, "ad_id", "user_id", as_of_date, 7)
    users_30 = aggregate_entity_distinct(events, "ad_id", "user_id", as_of_date, 30)

    feat = act_7.rename(
        columns={
            "impressions": "impressions_7d",
            "clicks": "clicks_7d",
            "conversions": "conversions_7d",
            "ctr": "ctr_7d",
        }
    )
    feat = feat.merge(
        act_30.rename(
            columns={
                "impressions": "impressions_30d",
                "clicks": "clicks_30d",
                "conversions": "conversions_30d",
                "ctr": "ctr_30d",
            }
        )[["ad_id", "impressions_30d", "clicks_30d", "conversions_30d", "ctr_30d"]],
        on="ad_id",
        how="outer",
    )
    feat = feat.merge(
        users_7.rename(columns={"distinct_user_id": "distinct_users_7d"}),
        on="ad_id",
        how="left",
    )
    feat = feat.merge(
        users_30.rename(columns={"distinct_user_id": "distinct_users_30d"}),
        on="ad_id",
        how="left",
    )
    feat["as_of_date"] = as_of_date.isoformat()
    for col in feat.columns:
        if col.startswith(("impressions_", "clicks_", "conversions_", "distinct_users_")):
            feat[col] = feat[col].fillna(0).astype(int)
        if col.startswith("ctr_"):
            feat[col] = feat[col].fillna(0.0)
    return feat


def _build_training_click(
    events: pd.DataFrame,
    user_feat: pd.DataFrame,
    ad_feat: pd.DataFrame,
) -> pd.DataFrame:
    impressions = events[events["event_type"] == "impression"].copy()
    impressions = add_time_features(impressions)
    impressions["label"] = impression_click_labels(impressions, events)

    user_cols = {
        "impressions_7d": "user_impressions_7d",
        "clicks_7d": "user_clicks_7d",
        "ctr_7d": "user_ctr_7d",
        "impressions_30d": "user_impressions_30d",
        "clicks_30d": "user_clicks_30d",
        "ctr_30d": "user_ctr_30d",
    }
    ad_cols = {
        "impressions_7d": "ad_impressions_7d",
        "clicks_7d": "ad_clicks_7d",
        "ctr_7d": "ad_ctr_7d",
        "impressions_30d": "ad_impressions_30d",
        "clicks_30d": "ad_clicks_30d",
        "ctr_30d": "ad_ctr_30d",
    }

    train = impressions.merge(
        user_feat[["user_id", *user_cols.keys()]].rename(columns=user_cols),
        on="user_id",
        how="left",
    )
    train = train.merge(
        ad_feat[["ad_id", *ad_cols.keys()]].rename(columns=ad_cols),
        on="ad_id",
        how="left",
    )

    for col in list(user_cols.values()) + list(ad_cols.values()):
        if col.endswith("_ctr_7d") or col.endswith("_ctr_30d"):
            train[col] = train[col].fillna(0.0)
        else:
            train[col] = train[col].fillna(0).astype(int)

    return train[[
        "interaction_id", "user_id", "ad_id", "event_timestamp", "event_date",
        "slot_position", "device_type", "country", "context_category", "placement",
        "hour_of_day", "day_of_week",
        "user_impressions_7d", "user_clicks_7d", "user_ctr_7d",
        "user_impressions_30d", "user_clicks_30d", "user_ctr_30d",
        "ad_impressions_7d", "ad_clicks_7d", "ad_ctr_7d",
        "ad_impressions_30d", "ad_clicks_30d", "ad_ctr_30d",
        "label",
    ]]


def run_offline_features(cfg: GeneratorConfig, logger: RunLogger) -> dict:
    started = time.time()
    out = cfg.output_dir
    offline_events = load_raw_offline_events(cfg)
    if offline_events.empty:
        raise DataQualityError(
            f"No offline events found at {out}/raw/user_ad_interactions. "
            "Run scripts/run_generator.py first."
        )

    user_feat = _build_user_offline_features(offline_events, cfg.end_date)
    ad_feat = _build_ad_offline_features(offline_events, cfg.end_date)
    training = _build_training_click(offline_events, user_feat, ad_feat)

    checks = [
        check_unique(user_feat, ["user_id"], "feat_user_offline"),
        check_schema_contract(user_feat, "gold.feat_user_offline", declared_columns("gold.feat_user_offline")),
        check_unique(ad_feat, ["ad_id"], "feat_ad_offline"),
        check_schema_contract(ad_feat, "gold.feat_ad_offline", declared_columns("gold.feat_ad_offline")),
        check_unique(training, ["interaction_id"], "feat_training_click"),
        check_schema_contract(training, "gold.feat_training_click", declared_columns("gold.feat_training_click")),
    ]

    write_table(user_feat, out, "gold", "feat_user_offline")
    write_table(ad_feat, out, "gold", "feat_ad_offline")
    write_table(training, out, "gold", "feat_training_click", partition_cols=["event_date"])

    logger.record(
        job="features_offline",
        table="feat_user_offline,feat_ad_offline,feat_training_click",
        status="success",
        input_rows_count=len(offline_events),
        output_rows_count=len(user_feat) + len(ad_feat) + len(training),
        started=started,
    )

    return {
        "user_feat_rows": len(user_feat),
        "ad_feat_rows": len(ad_feat),
        "training_rows": len(training),
        "training_positive_rate": round(float(training["label"].mean()), 4) if len(training) else 0.0,
        "checks": checks,
    }
