"""Kafka streaming path for the online feature store.

This package implements the event-driven alternative to the batch ``file``
streaming-features job:

* ``producer``  -- replays generated interaction events to a Kafka topic.
* ``windows``   -- in-memory rolling-window state + feature computation.
* ``consumer``  -- consumes events, updates rolling state per entity, and
                   upserts the latest feature vector into ClickHouse.
"""
