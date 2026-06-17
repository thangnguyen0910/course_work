import numpy as np

from src.storage.lakehouse import (
    write_table,
    read_table,
    check_unique,
    check_referential
)
from src.storage.lakehouse import RunLogger
from src.config import GeneratorConfig

import pandas as pd
import time

from src.storage.schema import declared_columns
from src.transformation.silver import check_schema_contract


def _surrogate(df: pd.DataFrame, surrogate_key: str) -> pd.DataFrame:
    df = df.reset_index(drop=True).copy()
    df.insert(0, surrogate_key, df.index + 1)
    return df

def _contract(df: pd.DataFrame, table: str) -> dict:
    return check_schema_contract(df, f"gold.{table}", declared_columns(f"gold.{table}"))

def _build_dimensions(
    out: str, users: pd.DataFrame, ads: pd.DataFrame, events: pd.DataFrame,
    logger: RunLogger
) -> tuple[dict[str, pd.DataFrame], list[dict]]:
    started = time.time()
    checks: list[dict] = []

    # Dimension user
    dim_user = _surrogate(
        users[["user_id", "signup_ts", "country", "age_bucket", "gender",
               "device_primary", "primary_interest", "segment", "is_premium"]],
        "user_key"
    )

    write_table(dim_user, out, "gold", "dim_user")
    checks.append(check_unique(dim_user, ["user_key"], "dim_user"))
    checks.append(_contract(dim_user, "dim_user"))

    # Dimension ad

    dim_ad = _surrogate(
        ads[["ad_id", "campaign_id", "advertiser_id", "category", "ad_format",
               "bid_type", "bid_price", "is_active"]],
        "ad_key"
    )
    write_table(dim_ad, out, "gold", "dim_ad")
    checks.append(check_unique(dim_ad, ["ad_key"], "dim_ad"))
    checks.append(_contract(dim_ad,"dim_ad"))

    dates = pd.to_datetime(sorted(events["event_date"].unique()))
    dim_date = pd.DataFrame({"calendar_date": dates})
    dim_date["date_key"] = dim_date["calendar_date"].dt.strftime("%Y%m%d").astype(int)
    dim_date["day_of_week"] = dim_date["calendar_date"].dt.day_name()
    dim_date["month"] = dim_date["calendar_date"].dt.month
    dim_date["year"] = dim_date["calendar_date"].dt.year
    dim_date["is_weekend"] = dim_date["calendar_date"].dt.dayofweek >= 5
    write_table(dim_date, out, "gold", "dim_date")
    checks.append(check_unique(dim_date, ["date_key"], "dim_date"))
    checks.append(_contract(dim_date,"dim_date"))

    event_types = sorted(events["event_type"].dropna().unique())
    dim_event_type = pd.DataFrame(
        {"event_type_key": range(1, len(event_types) + 1), "event_type": event_types}
    )

    write_table(dim_event_type, out, "gold", "dim_event_type")
    checks.append(_contract(dim_event_type,"dim_event_type"))

    logger.record(job="gold", table="dimensions", status="success",
                  input_rows_count=len(users) + len(ads), output_rows_count=len(dim_user) + len(dim_ad), started=started)

    dims = {"user": dim_user, "ad": dim_ad, "date": dim_date, "event_type": dim_event_type}
    return dims, checks

def _build_fact(out: str, events: pd.DataFrame, dims: dict[str, pd.DataFrame], logger: RunLogger) -> tuple[pd.DataFrame, pd.DataFrame, list[dict]]:
    started = time.time()
    dim_user, dim_ad = dims["user"], dims["ad"]

    fact = events.merge(dim_user[["user_id", "user_key"]], on="user_id", how="left")
    fact = fact.merge(dim_ad[["ad_id", "ad_key"]], on="ad_id", how="left")
    fact["date_key"] = pd.to_datetime(fact["event_date"]).dt.strftime("%Y%m%d").astype(int)
    fact = fact.merge(dims["event_type"], on="event_type", how="left")

    fact["is_impression"] = (fact["event_type"] == "impression").astype(int)
    fact["is_click"] = (fact["event_type"] == "click").astype(int)
    fact["is_conversion"] = (fact["event_type"] == "conversion").astype(int)

    fact_interaction = fact[[
        "interaction_id", "user_key", "ad_key", "date_key", "event_type_key",
        "event_timestamp", "created_ts", "session_id", "device_type",
        "slot_position", "is_impression", "is_click", "is_conversion",
        "bid_price", "cost", "dwell_time_ms", "is_late", "event_date"
    ]].copy()

    checks = [
        check_unique(fact_interaction, ["interaction_id"], "fact_interaction"),
        check_referential(fact_interaction, "user_key", dim_user, "user_key", "fact_interaction"),
        check_referential(fact_interaction, "ad_key", dim_ad, "ad_key", "fact_interaction"),
        _contract(fact_interaction,"fact_interaction"),
    ]

    write_table(fact_interaction, out, "gold", "fact_interaction", partition_cols=["event_date"])

    logger.record(job="gold", table="fact_interaction", status="success",
                  input_rows_count=len(events), output_rows_count=len(fact_interaction), started=started)

    return fact, fact_interaction, checks

def _build_obt(out: str, fact: pd.DataFrame, dim_ad: pd.DataFrame, logger: RunLogger) -> tuple[pd.DataFrame, list[dict]]:
    started = time.time()
    grp = fact.groupby(["ad_id", "event_date"])
    obt = grp.agg(
        impressions=("is_impression", "sum"),
        clicks=("is_click", "sum"),
        conversions=("is_conversion", "sum"),
        total_cost=("cost", "sum"),
        distinct_users=("user_key", "nunique"),
    ).reset_index()

    obt = obt.merge(
        dim_ad[["ad_id", "category", "ad_format", "advertiser_id", "campaign_id"]],
        on="ad_id", how="left"
    )
    obt["ctr"] = (obt["clicks"] / obt["impressions"].replace(0, np.nan)).astype("float64").round(3)
    obt["cvr"] = (obt["conversions"] / obt["clicks"].replace(0, np.nan)).astype("float64").round(3)

    table_name = "obt_ad_performance_daily"
    write_table(obt, out, "gold", table_name, partition_cols=["event_date"])
    checks = [
        check_unique(obt, ["ad_id", "event_date"], table_name),
        _contract(obt, table_name),
    ]

    logger.record(job="gold", table=table_name, status="success",
                  input_rows_count=len(fact), output_rows_count=len(obt), started=started)

    return obt, checks



def run_gold(cfg: GeneratorConfig, logger: RunLogger):
    engine = cfg.gold_engine
    if engine == "spark":
        # Imported lazily so the pandas path (and Airflow image) doesn't require pyspark.
        from src.transformation.gold_spark import run_gold_spark

        return run_gold_spark(cfg, logger)
    if engine != "pandas":
        raise ValueError(f"Unsupported gold_engine={engine!r}; use 'pandas' or 'spark'")
    return _run_gold_pandas(cfg, logger)


def _run_gold_pandas(cfg: GeneratorConfig, logger: RunLogger):
    out = cfg.output_dir

    users = read_table(out, "silver", "stg_user_profile")
    ads = read_table(out, "silver", "stg_ad_content")
    events = read_table(out, "silver", "stg_user_ad_interactions")
    events["event_timestamp"] = pd.to_datetime(events["event_timestamp"])

    dims, dim_checks = _build_dimensions(out, users, ads, events, logger)
    fact, fact_interactions, fact_checks = _build_fact(out, events, dims, logger)
    obt, obt_checks = _build_obt(out, fact, dims["ad"], logger)

    return {
        "checks": dim_checks + fact_checks + obt_checks,
        "fact_rows": len(fact_interactions),
        "obt_rows": len(obt),
        "gold_engine": "pandas",
    }

