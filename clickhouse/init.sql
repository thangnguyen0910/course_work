CREATE DATABASE IF NOT EXISTS ad_features;

-- Offline snapshot features (full replace each pipeline run)
CREATE TABLE IF NOT EXISTS ad_features.feat_user_offline
(
    user_id String,
    as_of_date String,
    impressions_7d UInt32,
    clicks_7d UInt32,
    conversions_7d UInt32,
    ctr_7d Float64,
    distinct_ads_7d UInt32,
    impressions_30d UInt32,
    clicks_30d UInt32,
    conversions_30d UInt32,
    ctr_30d Float64,
    distinct_ads_30d UInt32,
    loaded_at DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(loaded_at)
ORDER BY user_id;

CREATE TABLE IF NOT EXISTS ad_features.feat_ad_offline
(
    ad_id String,
    as_of_date String,
    impressions_7d UInt32,
    clicks_7d UInt32,
    conversions_7d UInt32,
    ctr_7d Float64,
    distinct_users_7d UInt32,
    impressions_30d UInt32,
    clicks_30d UInt32,
    conversions_30d UInt32,
    ctr_30d Float64,
    distinct_users_30d UInt32,
    loaded_at DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(loaded_at)
ORDER BY ad_id;

-- Offline training set (partitioned by event date)
CREATE TABLE IF NOT EXISTS ad_features.feat_training_click
(
    interaction_id String,
    user_id String,
    ad_id String,
    event_timestamp DateTime64(3),
    event_date String,
    slot_position Int32,
    device_type String,
    country String,
    context_category String,
    placement String,
    hour_of_day UInt8,
    day_of_week String,
    user_impressions_7d UInt32,
    user_clicks_7d UInt32,
    user_ctr_7d Float64,
    user_impressions_30d UInt32,
    user_clicks_30d UInt32,
    user_ctr_30d Float64,
    ad_impressions_7d UInt32,
    ad_clicks_7d UInt32,
    ad_ctr_7d Float64,
    ad_impressions_30d UInt32,
    ad_clicks_30d UInt32,
    ad_ctr_30d Float64,
    label UInt8,
    loaded_at DateTime DEFAULT now()
)
ENGINE = MergeTree()
PARTITION BY event_date
ORDER BY (event_date, interaction_id);

-- Streaming online feature store (point-in-time lookups)
CREATE TABLE IF NOT EXISTS ad_features.feat_stream_user_online
(
    user_id String,
    window_end_ts DateTime64(3),
    window_minutes UInt16,
    event_date String,
    impressions UInt32,
    clicks UInt32,
    conversions UInt32,
    ctr Float64,
    distinct_ads UInt32,
    distinct_sessions UInt32,
    avg_dwell_ms Float64,
    loaded_at DateTime DEFAULT now()
)
ENGINE = MergeTree()
PARTITION BY event_date
ORDER BY (user_id, window_end_ts);

CREATE TABLE IF NOT EXISTS ad_features.feat_stream_ad_online
(
    ad_id String,
    window_end_ts DateTime64(3),
    window_minutes UInt16,
    event_date String,
    impressions UInt32,
    clicks UInt32,
    conversions UInt32,
    ctr Float64,
    distinct_users UInt32,
    avg_dwell_ms Float64,
    loaded_at DateTime DEFAULT now()
)
ENGINE = MergeTree()
PARTITION BY event_date
ORDER BY (ad_id, window_end_ts);

CREATE TABLE IF NOT EXISTS ad_features.feat_stream_impression_enriched
(
    interaction_id String,
    user_id String,
    ad_id String,
    event_timestamp DateTime64(3),
    event_date String,
    slot_position Int32,
    device_type String,
    country String,
    context_category String,
    placement String,
    hour_of_day UInt8,
    user_impressions_7d UInt32,
    user_clicks_7d UInt32,
    user_ctr_7d Float64,
    ad_impressions_7d UInt32,
    ad_clicks_7d UInt32,
    ad_ctr_7d Float64,
    stream_user_impressions UInt32,
    stream_user_clicks UInt32,
    stream_user_ctr Float64,
    stream_ad_impressions UInt32,
    stream_ad_clicks UInt32,
    stream_ad_ctr Float64,
    label UInt8,
    loaded_at DateTime DEFAULT now()
)
ENGINE = MergeTree()
PARTITION BY event_date
ORDER BY (event_date, interaction_id);

-- Real-time online feature state (written by the Kafka consumer).

CREATE TABLE IF NOT EXISTS ad_features.feat_stream_user_online_rt
(
    user_id String,
    window_minutes UInt16,
    window_start_ts DateTime64(3),
    window_end_ts DateTime64(3),
    impressions UInt32,
    clicks UInt32,
    conversions UInt32,
    ctr Float64,
    distinct_ads UInt32,
    distinct_sessions UInt32,
    avg_dwell_ms Float64,
    updated_at DateTime64(3) DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY user_id;

CREATE TABLE IF NOT EXISTS ad_features.feat_stream_ad_online_rt
(
    ad_id String,
    window_minutes UInt16,
    window_start_ts DateTime64(3),
    window_end_ts DateTime64(3),
    impressions UInt32,
    clicks UInt32,
    conversions UInt32,
    ctr Float64,
    distinct_users UInt32,
    avg_dwell_ms Float64,
    updated_at DateTime64(3) DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY ad_id;
