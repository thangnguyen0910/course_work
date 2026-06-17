"""Kafka consumer: computes rolling online features per event and upserts to ClickHouse.

For every interaction event consumed from Kafka we:

1. update the rolling per-user and per-ad windows (``EntityWindows``),
2. recompute the affected entities' feature vectors, and
3. upsert the latest vector into the ``feat_stream_*_online_rt`` ClickHouse tables.

Upserts use ``ReplacingMergeTree`` keyed by entity id: re-inserting a row for an
entity supersedes the previous one (newest ``updated_at`` wins on merge), so a
lookup with ``FINAL`` always returns the current rolling feature vector.

Writes are micro-batched: we only flush *changed* entities, every
``flush_every`` events or ``flush_interval_sec`` seconds, to keep ClickHouse
inserts efficient instead of one INSERT per message.
"""

from __future__ import annotations

import json
import time

from src.config import GeneratorConfig
from src.storage.clickhouse_store import get_client, init_schema
from src.storage.lakehouse import RunLogger
from src.streaming.windows import EntityWindows, normalize_event

USER_RT_TABLE = "feat_stream_user_online_rt"
AD_RT_TABLE = "feat_stream_ad_online_rt"

_USER_COLUMNS = [
    "user_id", "window_minutes", "window_start_ts", "window_end_ts",
    "impressions", "clicks", "conversions", "ctr",
    "distinct_ads", "distinct_sessions", "avg_dwell_ms",
]
_AD_COLUMNS = [
    "ad_id", "window_minutes", "window_start_ts", "window_end_ts",
    "impressions", "clicks", "conversions", "ctr",
    "distinct_users", "avg_dwell_ms",
]


def build_consumer(cfg: GeneratorConfig):
    from kafka import KafkaConsumer

    return KafkaConsumer(
        cfg.kafka_topic,
        bootstrap_servers=cfg.kafka_bootstrap_servers.split(","),
        group_id=cfg.kafka_consumer_group,
        auto_offset_reset=cfg.kafka_auto_offset_reset,
        enable_auto_commit=True,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )


class FeatureState:
    """Holds rolling windows + dirty tracking and flushes upserts to ClickHouse."""

    def __init__(self, cfg: GeneratorConfig) -> None:
        self.cfg = cfg
        window = cfg.stream_feature_window_in_minutes
        self.user_windows = EntityWindows(window, "user_id", "ad_id", track_sessions=True)
        self.ad_windows = EntityWindows(window, "ad_id", "user_id")
        self.dirty_users: set[str] = set()
        self.dirty_ads: set[str] = set()
        self._seen_ids: set[str] = set()
        self.client = get_client(cfg)
        self.db = cfg.clickhouse_database

    def process(self, record: dict) -> bool:
        event = normalize_event(record)
        if event is None:
            return False

        # Drop duplicate events (the generator injects ~1.5% duplicates).
        interaction_id = record.get("interaction_id")
        if interaction_id is not None:
            if interaction_id in self._seen_ids:
                return False
            self._seen_ids.add(interaction_id)
            if len(self._seen_ids) > 500_000:
                self._seen_ids.clear()

        self.dirty_users.add(self.user_windows.add(event))
        self.dirty_ads.add(self.ad_windows.add(event))
        return True

    def flush(self) -> int:
        written = 0
        written += self._flush_entity(
            self.dirty_users, self.user_windows, USER_RT_TABLE, _USER_COLUMNS
        )
        written += self._flush_entity(
            self.dirty_ads, self.ad_windows, AD_RT_TABLE, _AD_COLUMNS
        )
        return written

    def _flush_entity(self, dirty, windows, table, columns) -> int:
        if not dirty:
            return 0
        rows = []
        for entity_id in dirty:
            feats = windows.features(entity_id)
            rows.append([feats[col] for col in columns])
        self.client.insert(f"{self.db}.{table}", rows, column_names=columns)
        count = len(rows)
        dirty.clear()
        return count


def run_consumer(
    cfg: GeneratorConfig,
    logger: RunLogger | None = None,
    *,
    flush_every: int = 500,
    flush_interval_sec: float = 1.0,
    idle_timeout_sec: float = 15.0,
    max_messages: int | None = None,
) -> dict:
    """Consume events and continuously upsert online features into ClickHouse.

    The loop stops after ``idle_timeout_sec`` with no new messages (handy for a
    bounded replay/demo) or after ``max_messages`` if provided.
    """
    started = time.time()
    init_schema(cfg)
    state = FeatureState(cfg)
    consumer = build_consumer(cfg)

    processed = 0
    skipped = 0
    upserts = 0
    since_flush = 0
    last_flush = time.time()
    last_message = time.time()

    try:
        while True:
            batch = consumer.poll(timeout_ms=1000, max_records=flush_every)
            now = time.time()

            if not batch:
                if since_flush:
                    upserts += state.flush()
                    since_flush = 0
                    last_flush = now
                if now - last_message >= idle_timeout_sec:
                    break
                continue

            last_message = now
            for _tp, messages in batch.items():
                for message in messages:
                    if state.process(message.value):
                        processed += 1
                        since_flush += 1
                    else:
                        skipped += 1

            if since_flush >= flush_every or (now - last_flush) >= flush_interval_sec:
                upserts += state.flush()
                since_flush = 0
                last_flush = now

            if max_messages and processed >= max_messages:
                break

        upserts += state.flush()
    finally:
        consumer.close()

    if logger is not None:
        logger.record(
            job="kafka_consumer",
            table=f"{USER_RT_TABLE},{AD_RT_TABLE}",
            status="success",
            input_rows_count=processed + skipped,
            output_rows_count=upserts,
            started=started,
        )

    return {
        "kafka_topic": cfg.kafka_topic,
        "events_processed": processed,
        "events_skipped": skipped,
        "feature_upserts": upserts,
        "online_tables": [USER_RT_TABLE, AD_RT_TABLE],
    }
