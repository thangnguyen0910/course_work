from __future__ import annotations

import time

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from src.config import GeneratorConfig
from src.storage.lakehouse import RunLogger
from src.storage.schema import declared_columns
from src.storage.spark_io import read_silver_table, write_gold_table
from src.storage.spark_session import create_spark_session
from src.transformation.spark_checks import (
    check_referential_spark,
    check_schema_contract_spark,
    check_unique_spark,
)


def _contract(df: DataFrame, table: str) -> dict:
    return check_schema_contract_spark(
        df, f"gold.{table}", declared_columns(f"gold.{table}")
    )


def _surrogate(df: DataFrame, key_col: str, surrogate_key: str, order_col: str) -> DataFrame:
    window = Window.orderBy(order_col)
    return df.withColumn(surrogate_key, F.row_number().over(window))


def _build_dimensions(
    spark,
    output_dir: str,
    users: DataFrame,
    ads: DataFrame,
    events: DataFrame,
    logger: RunLogger,
) -> tuple[dict[str, DataFrame], list[dict]]:
    started = time.time()
    checks: list[dict] = []

    dim_user = _surrogate(
        users.select(
            "user_id",
            "signup_ts",
            "country",
            "age_bucket",
            "gender",
            "device_primary",
            "primary_interest",
            "segment",
            "is_premium",
        ),
        "user_id",
        "user_key",
        "user_id",
    )
    write_gold_table(dim_user, output_dir, "dim_user")
    checks.append(check_unique_spark(dim_user, ["user_key"], "dim_user"))
    checks.append(_contract(dim_user, "dim_user"))

    dim_ad = _surrogate(
        ads.select(
            "ad_id",
            "campaign_id",
            "advertiser_id",
            "category",
            "ad_format",
            "bid_type",
            "bid_price",
            "is_active",
        ),
        "ad_id",
        "ad_key",
        "ad_id",
    )
    write_gold_table(dim_ad, output_dir, "dim_ad")
    checks.append(check_unique_spark(dim_ad, ["ad_key"], "dim_ad"))
    checks.append(_contract(dim_ad, "dim_ad"))

    dim_date = (
        events.select(F.to_date("event_date").alias("calendar_date"))
        .distinct()
        .withColumn("date_key", F.date_format("calendar_date", "yyyyMMdd").cast("int"))
        .withColumn("day_of_week", F.date_format("calendar_date", "EEEE"))
        .withColumn("month", F.month("calendar_date"))
        .withColumn("year", F.year("calendar_date"))
        .withColumn("is_weekend", F.dayofweek("calendar_date").isin(1, 7))
    )
    write_gold_table(dim_date, output_dir, "dim_date")
    checks.append(check_unique_spark(dim_date, ["date_key"], "dim_date"))
    checks.append(_contract(dim_date, "dim_date"))

    event_types = events.select("event_type").where(F.col("event_type").isNotNull()).distinct()
    dim_event_type = (
        event_types.withColumn(
            "event_type_key",
            F.row_number().over(Window.orderBy("event_type")),
        )
        .select("event_type_key", "event_type")
    )
    write_gold_table(dim_event_type, output_dir, "dim_event_type")
    checks.append(_contract(dim_event_type, "dim_event_type"))

    user_count = users.count()
    ad_count = ads.count()
    dim_user_count = dim_user.count()
    dim_ad_count = dim_ad.count()
    logger.record(
        job="gold",
        table="dimensions",
        status="success",
        input_rows_count=user_count + ad_count,
        output_rows_count=dim_user_count + dim_ad_count,
        started=started,
    )

    dims = {
        "user": dim_user,
        "ad": dim_ad,
        "date": dim_date,
        "event_type": dim_event_type,
    }
    return dims, checks


def _build_fact(
    output_dir: str,
    events: DataFrame,
    dims: dict[str, DataFrame],
    logger: RunLogger,
) -> tuple[DataFrame, DataFrame, list[dict]]:
    started = time.time()
    dim_user, dim_ad = dims["user"], dims["ad"]

    fact = (
        events.join(dim_user.select("user_id", "user_key"), on="user_id", how="left")
        .join(dim_ad.select("ad_id", "ad_key"), on="ad_id", how="left")
        .withColumn("date_key", F.date_format(F.to_date("event_date"), "yyyyMMdd").cast("int"))
        .join(dims["event_type"], on="event_type", how="left")
        .withColumn("is_impression", F.when(F.col("event_type") == "impression", 1).otherwise(0))
        .withColumn("is_click", F.when(F.col("event_type") == "click", 1).otherwise(0))
        .withColumn("is_conversion", F.when(F.col("event_type") == "conversion", 1).otherwise(0))
    )

    fact_interaction = fact.select(
        "interaction_id",
        "user_key",
        "ad_key",
        "date_key",
        "event_type_key",
        "event_timestamp",
        "created_ts",
        "session_id",
        "device_type",
        "slot_position",
        "is_impression",
        "is_click",
        "is_conversion",
        "bid_price",
        "cost",
        "dwell_time_ms",
        "is_late",
        "event_date",
    )

    checks = [
        check_unique_spark(fact_interaction, ["interaction_id"], "fact_interaction"),
        check_referential_spark(
            fact_interaction, "user_key", dim_user, "user_key", "fact_interaction"
        ),
        check_referential_spark(
            fact_interaction, "ad_key", dim_ad, "ad_key", "fact_interaction"
        ),
        _contract(fact_interaction, "fact_interaction"),
    ]

    write_gold_table(
        fact_interaction,
        output_dir,
        "fact_interaction",
        partition_cols=["event_date"],
    )

    event_count = events.count()
    fact_count = fact_interaction.count()
    logger.record(
        job="gold",
        table="fact_interaction",
        status="success",
        input_rows_count=event_count,
        output_rows_count=fact_count,
        started=started,
    )

    return fact, fact_interaction, checks


def _build_obt(
    output_dir: str,
    fact: DataFrame,
    dim_ad: DataFrame,
    logger: RunLogger,
) -> tuple[DataFrame, list[dict]]:
    started = time.time()
    obt = (
        fact.groupBy("ad_id", "event_date")
        .agg(
            F.sum("is_impression").alias("impressions"),
            F.sum("is_click").alias("clicks"),
            F.sum("is_conversion").alias("conversions"),
            F.sum("cost").alias("total_cost"),
            F.countDistinct("user_key").alias("distinct_users"),
        )
        .join(
            dim_ad.select("ad_id", "category", "ad_format", "advertiser_id", "campaign_id"),
            on="ad_id",
            how="left",
        )
        .withColumn(
            "ctr",
            F.round(
                F.col("clicks") / F.when(F.col("impressions") == 0, F.lit(None)).otherwise(
                    F.col("impressions")
                ),
                3,
            ),
        )
        .withColumn(
            "cvr",
            F.round(
                F.col("conversions")
                / F.when(F.col("clicks") == 0, F.lit(None)).otherwise(F.col("clicks")),
                3,
            ),
        )
    )

    table_name = "obt_ad_performance_daily"
    write_gold_table(obt, output_dir, table_name, partition_cols=["event_date"])
    checks = [
        check_unique_spark(obt, ["ad_id", "event_date"], table_name),
        _contract(obt, table_name),
    ]

    fact_count = fact.count()
    obt_count = obt.count()
    logger.record(
        job="gold",
        table=table_name,
        status="success",
        input_rows_count=fact_count,
        output_rows_count=obt_count,
        started=started,
    )

    return obt, checks


def run_gold_spark(cfg: GeneratorConfig, logger: RunLogger) -> dict:
    spark = create_spark_session(cfg)
    try:
        users = read_silver_table(spark, cfg.output_dir, "stg_user_profile")
        ads = read_silver_table(spark, cfg.output_dir, "stg_ad_content")
        events = read_silver_table(spark, cfg.output_dir, "stg_user_ad_interactions")

        dims, dim_checks = _build_dimensions(
            spark, cfg.output_dir, users, ads, events, logger
        )
        fact, fact_interaction, fact_checks = _build_fact(
            cfg.output_dir, events, dims, logger
        )
        obt, obt_checks = _build_obt(cfg.output_dir, fact, dims["ad"], logger)

        return {
            "checks": dim_checks + fact_checks + obt_checks,
            "fact_rows": fact_interaction.count(),
            "obt_rows": obt.count(),
            "gold_engine": "spark",
        }
    finally:
        spark.stop()
