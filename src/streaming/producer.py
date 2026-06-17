"""Kafka producer: replays generated stream events onto a Kafka topic.

The generator already writes the synthetic live-traffic window as minute
partitioned JSONL under ``{output_dir}/stream/user_ad_interactions``. Rather than
couple Kafka into the generator, this producer simply replays those records to
Kafka in event-time order, which keeps the ``file`` path fully intact and makes
Kafka a thin transport layer on top.

Events are keyed by ``user_id`` so all events for a user land on the same
partition (preserving per-user ordering for the consumer's rolling windows).
"""

from __future__ import annotations

import json
import time
from pathlib import Path

from src.config import GeneratorConfig
from src.storage.lakehouse import RunLogger
from src.streaming.windows import parse_timestamp


def _stream_dir(cfg: GeneratorConfig) -> Path:
    return Path(cfg.output_dir) / "stream" / "user_ad_interactions"


def build_producer(cfg: GeneratorConfig):
    from kafka import KafkaProducer

    return KafkaProducer(
        bootstrap_servers=cfg.kafka_bootstrap_servers.split(","),
        value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k is not None else None,
        acks="all",
        linger_ms=50,
        retries=3,
    )


def _iter_events(cfg: GeneratorConfig):
    """Yield raw event dicts from the JSONL stream files in event-time order."""
    files = sorted(_stream_dir(cfg).glob("*.jsonl"))
    records: list[dict] = []
    for path in files:
        for line in path.read_text().splitlines():
            line = line.strip()
            if line:
                records.append(json.loads(line))

    records.sort(key=lambda r: (parse_timestamp(r.get("event_timestamp")) or _MIN_TS))
    yield from records


_MIN_TS = parse_timestamp("1970-01-01T00:00:00")


def produce_events(
    cfg: GeneratorConfig,
    logger: RunLogger | None = None,
    *,
    rate_per_sec: float | None = None,
    limit: int | None = None,
) -> dict:
    """Publish stream events to Kafka.

    ``rate_per_sec`` throttles to roughly N events/sec to mimic live traffic
    (``None`` sends as fast as possible). ``limit`` caps the number of events.
    """
    started = time.time()
    producer = build_producer(cfg)
    sleep_per = (1.0 / rate_per_sec) if rate_per_sec and rate_per_sec > 0 else 0.0

    sent = 0
    try:
        for record in _iter_events(cfg):
            key = record.get("user_id")
            key = str(key) if key is not None else None
            producer.send(cfg.kafka_topic, key=key, value=record)
            sent += 1
            if sleep_per:
                time.sleep(sleep_per)
            if limit and sent >= limit:
                break
        producer.flush()
    finally:
        producer.close()

    if logger is not None:
        logger.record(
            job="kafka_producer",
            table=cfg.kafka_topic,
            status="success",
            input_rows_count=sent,
            output_rows_count=sent,
            started=started,
        )

    return {
        "kafka_topic": cfg.kafka_topic,
        "events_produced": sent,
        "bootstrap_servers": cfg.kafka_bootstrap_servers,
    }
