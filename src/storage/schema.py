from dataclasses import dataclass, field

@dataclass(frozen=True)
class Column:
    name: str
    dtype: str
    description: str
    tags: tuple[str, ...] = ()

@dataclass(frozen=True)
class Table:
    name: str
    layer: str
    grain: str
    description: str
    columns: list[Column] = field(default_factory=list)

_AUDIT = [
    Column("ingest_ts", "timestamp", "When this one was ingested to lakehouse", ("audit", )),
    Column("source", "string", "Source of the row", ("audit",)),
    Column("batch_id", "string", "Identifier of the ingestion batch that loaded this row", ("audit",)),
]

TABLES: list[Table] = [

    ####################### Silver tables #########################################

    Table(
        "silver.stg_user_profile", "silver", "one row per user",
        "Cleaned, deduplicated user table (latest record per user_id)",
        [
            Column("user_id", "string", "Unique user identifier", ("key", )),
            Column("signup_ts", "timestamp", "Account creation timestamp"),
            Column("country", "string", "User country"),
            Column("age_bucket", "string", "User age range"),
            Column("gender", "string", "User gender"),
            Column("device_primary", "string", "most used electronic device"),
            Column("primary_interest", "string", "user main interest"),
            Column("segment", "string", "current user segment"),
            Column("is_premium", "boolean", "whether this user is premium"),
            Column("created_ts", "timestamp", "source record creation timestamp"),
            *_AUDIT,
        ]
    ),
    Table(
        "silver.stg_ad_content", "silver", "one row per ad",
        "Cleaned, deduplicated ad table",
        [
            Column("ad_id", "string", "Unique ad identifier", ("key",)),
            Column("campaign_id", "string", "The campaign identifier"),
            Column("advertiser_id", "string", "Owning advertiser identifier"),
            Column("category", "string", "The ad category"),
            Column("ad_format", "string", "The ad type"),
            Column("bid_type", "string", "The ad pricing model"),
            Column("bid_price", "double", "The ad price"),
            Column("target_age_bucket", "string", "The target age for the ads"),
            Column("target_gender", "string", "The target gender for given ads"),
            Column("created_ts", "timestamp", "Ad creation timestamp"),
            Column("is_active", "boolean", "Whether the ad is active"),
            *_AUDIT,
        ]
    ),
    Table(
        "silver.stg_user_ad_interactions", "silver", "one row per interaction event",
        "Unified, deduplicate user ad interaction",
        [
            Column("interaction_id", "string", "Unique event identifier", ("key",)),
            Column("event_timestamp", "timestamp", "Event time (when it actually happened)"),
            Column("created_ts", "string", "Ingestion timestamp"),
            Column("user_id", "string", "user id timestamp", ("key",)),
            Column("ad_id", "string", "Advertiser identifier", ("key",)),
            Column("event_type", "string", "impression, click or conversion"),
            Column("session_id", "string", "session that event occurs"),
            Column("device_type", "string", "standard device type"),
            Column("country", "string", "user country at event time"),
            Column("context_category", "string", "content category"),
            Column("slot_position", "int", "slot rank "),
            Column("bid_price", "double", "bid associate with the ad"),
            Column("cost", "double", "charged cost for the event"),
            Column("placement", "string", "surface placement for the event"),
            Column("dwell_time_ms", "double", "time spent on the event"),
            Column("creative_variant", "string", "A/B creative variant of the event"),
            Column("event_date", "string", "partition column derived from the event_timestamp"),
            Column("event_hour", "timestamp", "event timestamp floored to the hour"),
            Column("is_late", "boolean", "True if created_ts > event_timestamp"),
        ]
    ),

    ############## Gold tables ############################

    Table(
        "gold.dim_user", "gold", "one row per user",
        "User dimension for star schema",
        [
            Column("user_key", "int", "Surrogate key for fact_interaction", ("key",)),
            Column("user_id", "string", "original user id"),
            Column("signup_ts", "timestamp", "account creation timestamp"),
            Column("country", "string", "User country"),
            Column("age_bucket", "string", "Age band"),
            Column("gender", "string", "Gender"),
            Column("device_primary", "string", "Primary device type"),
            Column("primary_interest", "string", "Interest of user"),
            Column("segment", "string", "User's segment"),
            Column("is_premium", "boolean", "Interest of user"),
        ]
    ),
    Table(
        "gold.dim_ad", "gold", "one row per ad",
        "ad dimension for star schema",
        [
            Column("ad_key", "int", "Surrogate key for fact_interaction", ("key",)),
            Column("ad_id", "string", "original ad id"),
            Column("campaign_id", "string", "campaign ad id"),
            Column("advertiser_id", "string", "Owning advertiser identifier"),
            Column("category", "string", "The ad category"),
            Column("ad_format", "string", "The ad format"),
            Column("bid_type", "string", "The ad pricing model"),
            Column("bid_price", "double", "The ad price"),
            Column("is_active", "boolean", "servable flag")
        ]
    ),
    Table(
        "gold.dim_date", "gold", "one row per calendar day",
        "Date dimension covering all dates",
        [
            Column("date_key", "int", "Surrogate key for date", ("key",)),
            Column("calendar_date", "timestamp", "Calendar date"),
            Column("day_of_week", "string", "Weekday name"),
            Column("month", "int", "Month number"),
            Column("year", "int", "Calendar year"),
            Column("is_weekend", "boolean", "Whether the calendar day is weekend"),
        ]
    ),
    Table(
        "gold.dim_event_type", "gold", "one row per event type",
        "look up dimension for interaction event type",
        [
            Column("event_type_key", "int", "surrogate key for event type", ("key",)),
            Column("event_type", "string", "impression, click or conversion"),
        ]
    ),
    Table(
        "gold.fact_interaction", "gold", "one row per interaction event",
        "Central fact table: foreign keys to all dimensions plus event measures",
        [
            Column("interaction_id", "string", "Degenerate key / unique event id", ("key",)),
            Column("user_key", "int", "FK to dim_user", ("key",)),
            Column("ad_key", "int", "FK to dim_ad", ("key",)),
            Column("date_key", "int", "FK to dim_date", ("key",)),
            Column("event_type_key", "int", "FK to dim_event_type", ("key",)),
            Column("event_timestamp", "timestamp", "Event time"),
            Column("created_ts", "timestamp", "Record/ingest time"),
            Column("session_id", "string", "session identifier"),
            Column("device_type", "string", "standardized event type"),
            Column("slot_position", "int", "ad slot rank"),
            Column("is_impression", "int", "interaction is impression or not"),
            Column("is_click", "int", "interaction is click or not"),
            Column("is_conversion", "int", "interaction is conversion or not"),
            Column("bid_price", "double", "Bid associated with ad"),
            Column("cost", "double", "charged cost for the event"),
            Column("dwell_time_ms", "double", "Dwell time in ms"),
            Column("is_late", "boolean", "out-of-order arrival flag"),
            Column("event_date", "string", "partition column", ("partition",)),
        ]
    ),
    Table(
        "gold.obt_ad_performance_daily", "gold", "one row per ad per day",
        "Aggregated one big table for daily ad",
        [
            Column("ad_id", "string", "Ad identifier", ("key",)),
            Column("event_date", "string", "Performance date partition"),
            Column("impressions", "int", "Impression count for the ad/day"),
            Column("clicks", "int", "Click count for the ad/day"),
            Column("conversions", "int", "Conversion count for the ad/day"),
            Column("total_cost", "double", "Cost for the ad/day"),
            Column("distinct_users", "int", "Unique user reached"),
            Column("category", "string", "Ad category"),
            Column("ad_format", "string", "ad format"),
            Column("advertiser_id", "string", "advertiser identifier"),
            Column("campaign_id", "string", "campaign identifier"),
            Column("ctr", "double", "click through rate"),
            Column("cvr", "double", "conversion rate"),
        ]
    ),

    ############## Gold ML feature tables ############################

    Table(
        "gold.feat_user_offline", "gold", "one row per user",
        "Batch user activity features for ML (7d/30d lookback as of offline cutoff)",
        [
            Column("user_id", "string", "User identifier", ("key",)),
            Column("as_of_date", "string", "Feature snapshot date"),
            Column("impressions_7d", "int", "Impressions in last 7 days"),
            Column("clicks_7d", "int", "Clicks in last 7 days"),
            Column("conversions_7d", "int", "Conversions in last 7 days"),
            Column("ctr_7d", "double", "Click-through rate over 7 days"),
            Column("distinct_ads_7d", "int", "Distinct ads seen in 7 days"),
            Column("impressions_30d", "int", "Impressions in last 30 days"),
            Column("clicks_30d", "int", "Clicks in last 30 days"),
            Column("conversions_30d", "int", "Conversions in last 30 days"),
            Column("ctr_30d", "double", "Click-through rate over 30 days"),
            Column("distinct_ads_30d", "int", "Distinct ads seen in 30 days"),
        ]
    ),
    Table(
        "gold.feat_ad_offline", "gold", "one row per ad",
        "Batch ad performance features for ML (7d/30d lookback as of offline cutoff)",
        [
            Column("ad_id", "string", "Ad identifier", ("key",)),
            Column("as_of_date", "string", "Feature snapshot date"),
            Column("impressions_7d", "int", "Impressions in last 7 days"),
            Column("clicks_7d", "int", "Clicks in last 7 days"),
            Column("conversions_7d", "int", "Conversions in last 7 days"),
            Column("ctr_7d", "double", "Click-through rate over 7 days"),
            Column("distinct_users_7d", "int", "Distinct users reached in 7 days"),
            Column("impressions_30d", "int", "Impressions in last 30 days"),
            Column("clicks_30d", "int", "Clicks in last 30 days"),
            Column("conversions_30d", "int", "Conversions in last 30 days"),
            Column("ctr_30d", "double", "Click-through rate over 30 days"),
            Column("distinct_users_30d", "int", "Distinct users reached in 30 days"),
        ]
    ),
    Table(
        "gold.feat_training_click", "gold", "one row per offline impression",
        "Offline click-prediction training set with batch features and label",
        [
            Column("interaction_id", "string", "Impression event id", ("key",)),
            Column("user_id", "string", "User identifier", ("key",)),
            Column("ad_id", "string", "Ad identifier", ("key",)),
            Column("event_timestamp", "timestamp", "Impression time"),
            Column("event_date", "string", "Partition date", ("partition",)),
            Column("slot_position", "int", "Ad slot rank"),
            Column("device_type", "string", "Device at impression time"),
            Column("country", "string", "User country"),
            Column("context_category", "string", "Content category"),
            Column("placement", "string", "Ad placement surface"),
            Column("hour_of_day", "int", "Hour of impression (0-23)"),
            Column("day_of_week", "string", "Weekday name"),
            Column("user_impressions_7d", "int", "User impressions in prior 7d"),
            Column("user_clicks_7d", "int", "User clicks in prior 7d"),
            Column("user_ctr_7d", "double", "User CTR in prior 7d"),
            Column("user_impressions_30d", "int", "User impressions in prior 30d"),
            Column("user_clicks_30d", "int", "User clicks in prior 30d"),
            Column("user_ctr_30d", "double", "User CTR in prior 30d"),
            Column("ad_impressions_7d", "int", "Ad impressions in prior 7d"),
            Column("ad_clicks_7d", "int", "Ad clicks in prior 7d"),
            Column("ad_ctr_7d", "double", "Ad CTR in prior 7d"),
            Column("ad_impressions_30d", "int", "Ad impressions in prior 30d"),
            Column("ad_clicks_30d", "int", "Ad clicks in prior 30d"),
            Column("ad_ctr_30d", "double", "Ad CTR in prior 30d"),
            Column("label", "int", "1 if impression led to click in same session"),
        ]
    ),
    Table(
        "gold.feat_stream_user_online", "gold", "one row per user per window snapshot",
        "Rolling-window user features from streaming events",
        [
            Column("user_id", "string", "User identifier", ("key",)),
            Column("window_end_ts", "timestamp", "End of rolling window (inclusive)"),
            Column("window_minutes", "int", "Rolling window size in minutes"),
            Column("event_date", "string", "Partition date", ("partition",)),
            Column("impressions", "int", "Impressions in window"),
            Column("clicks", "int", "Clicks in window"),
            Column("conversions", "int", "Conversions in window"),
            Column("ctr", "double", "Click-through rate in window"),
            Column("distinct_ads", "int", "Distinct ads in window"),
            Column("distinct_sessions", "int", "Distinct sessions in window"),
            Column("avg_dwell_ms", "double", "Average dwell time in window"),
        ]
    ),
    Table(
        "gold.feat_stream_ad_online", "gold", "one row per ad per window snapshot",
        "Rolling-window ad features from streaming events",
        [
            Column("ad_id", "string", "Ad identifier", ("key",)),
            Column("window_end_ts", "timestamp", "End of rolling window (inclusive)"),
            Column("window_minutes", "int", "Rolling window size in minutes"),
            Column("event_date", "string", "Partition date", ("partition",)),
            Column("impressions", "int", "Impressions in window"),
            Column("clicks", "int", "Clicks in window"),
            Column("conversions", "int", "Conversions in window"),
            Column("ctr", "double", "Click-through rate in window"),
            Column("distinct_users", "int", "Distinct users in window"),
            Column("avg_dwell_ms", "double", "Average dwell time in window"),
        ]
    ),
    Table(
        "gold.feat_stream_impression_enriched", "gold", "one row per stream impression",
        "Stream impressions enriched with offline batch + realtime rolling features",
        [
            Column("interaction_id", "string", "Impression event id", ("key",)),
            Column("user_id", "string", "User identifier", ("key",)),
            Column("ad_id", "string", "Ad identifier", ("key",)),
            Column("event_timestamp", "timestamp", "Impression time"),
            Column("event_date", "string", "Partition date", ("partition",)),
            Column("slot_position", "int", "Ad slot rank"),
            Column("device_type", "string", "Device at impression time"),
            Column("country", "string", "User country"),
            Column("context_category", "string", "Content category"),
            Column("placement", "string", "Ad placement surface"),
            Column("hour_of_day", "int", "Hour of impression (0-23)"),
            Column("user_impressions_7d", "int", "Offline user impressions (7d)"),
            Column("user_clicks_7d", "int", "Offline user clicks (7d)"),
            Column("user_ctr_7d", "double", "Offline user CTR (7d)"),
            Column("ad_impressions_7d", "int", "Offline ad impressions (7d)"),
            Column("ad_clicks_7d", "int", "Offline ad clicks (7d)"),
            Column("ad_ctr_7d", "double", "Offline ad CTR (7d)"),
            Column("stream_user_impressions", "int", "User impressions in rolling window"),
            Column("stream_user_clicks", "int", "User clicks in rolling window"),
            Column("stream_user_ctr", "double", "User CTR in rolling window"),
            Column("stream_ad_impressions", "int", "Ad impressions in rolling window"),
            Column("stream_ad_clicks", "int", "Ad clicks in rolling window"),
            Column("stream_ad_ctr", "double", "Ad CTR in rolling window"),
            Column("label", "int", "1 if impression led to click in same session"),
        ]
    ),

]

BY_NAME: dict[str, Table] = {t.name: t for t in TABLES}

def declared_columns(name: str) -> list[str]:
    table = BY_NAME.get(name)
    return [c.name for c in table.columns] if table else []