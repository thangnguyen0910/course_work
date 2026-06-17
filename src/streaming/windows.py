"""In-memory rolling-window state for the streaming consumer.

Each entity (a ``user_id`` or an ``ad_id``) keeps a time-ordered buffer of its
recent events. On every new event we drop anything older than the window and
recompute the aggregate feature vector for that entity. The aggregates mirror
the batch ``_rolling_entity_features`` logic in ``src/features/streaming.py`` so
the online (Kafka) and batch (file) paths produce comparable features.
"""

from __future__ import annotations

import datetime as dt
from collections import defaultdict, deque
from dataclasses import dataclass


@dataclass
class StreamEvent:
    """A normalized interaction event ready for windowed aggregation."""

    event_timestamp: dt.datetime
    event_type: str
    user_id: str
    ad_id: str
    session_id: str | None
    dwell_time_ms: float | None


def parse_timestamp(value) -> dt.datetime | None:
    """Parse an event timestamp coming off Kafka (ISO string or datetime)."""
    if value is None:
        return None
    if isinstance(value, dt.datetime):
        return value
    text = str(value).strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1]
    try:
        return dt.datetime.fromisoformat(text)
    except ValueError:
        # Last resort: drop fractional seconds / timezone suffixes we can't parse.
        try:
            return dt.datetime.fromisoformat(text.split("+")[0].split(".")[0])
        except ValueError:
            return None


def normalize_event(record: dict) -> StreamEvent | None:
    """Turn a raw Kafka message dict into a ``StreamEvent`` (or ``None`` to skip)."""
    ts = parse_timestamp(record.get("event_timestamp"))
    event_type = record.get("event_type")
    user_id = record.get("user_id")
    ad_id = record.get("ad_id")
    if ts is None or not event_type or not user_id or not ad_id:
        return None

    dwell = record.get("dwell_time_ms")
    try:
        dwell = float(dwell) if dwell is not None else None
    except (TypeError, ValueError):
        dwell = None

    return StreamEvent(
        event_timestamp=ts,
        event_type=str(event_type),
        user_id=str(user_id),
        ad_id=str(ad_id),
        session_id=record.get("session_id"),
        dwell_time_ms=dwell,
    )


class EntityWindows:
    """Maintains per-entity rolling buffers and computes feature vectors.

    ``entity_field``   -- which id this window is keyed on ("user_id" / "ad_id").
    ``distinct_field`` -- the column counted as ``distinct_*`` (the *other* id).
    ``track_sessions`` -- also count distinct sessions (used for user windows).
    """

    def __init__(
        self,
        window_minutes: int,
        entity_field: str,
        distinct_field: str,
        track_sessions: bool = False,
    ) -> None:
        self.window = dt.timedelta(minutes=window_minutes)
        self.window_minutes = window_minutes
        self.entity_field = entity_field
        self.distinct_field = distinct_field
        self.track_sessions = track_sessions
        self._buffers: dict[str, deque[StreamEvent]] = defaultdict(deque)

    def add(self, event: StreamEvent) -> str:
        """Append an event to its entity buffer, evict stale rows, return entity id."""
        entity_id = getattr(event, self.entity_field)
        buf = self._buffers[entity_id]
        buf.append(event)
        self._evict(buf, event.event_timestamp)
        return entity_id

    def _evict(self, buf: deque[StreamEvent], now: dt.datetime) -> None:
        cutoff = now - self.window
        while buf and buf[0].event_timestamp <= cutoff:
            buf.popleft()

    def features(self, entity_id: str) -> dict:
        """Compute the current rolling feature vector for one entity."""
        buf = self._buffers[entity_id]
        impressions = clicks = conversions = 0
        distinct: set[str] = set()
        sessions: set[str] = set()
        dwell_sum = 0.0
        dwell_count = 0
        window_end = buf[-1].event_timestamp if buf else None

        for ev in buf:
            if ev.event_type == "impression":
                impressions += 1
                if ev.dwell_time_ms is not None:
                    dwell_sum += ev.dwell_time_ms
                    dwell_count += 1
            elif ev.event_type == "click":
                clicks += 1
            elif ev.event_type == "conversion":
                conversions += 1

            distinct_val = getattr(ev, self.distinct_field, None)
            if distinct_val:
                distinct.add(distinct_val)
            if self.track_sessions and ev.session_id:
                sessions.add(ev.session_id)

        ctr = round(clicks / impressions, 4) if impressions else 0.0
        avg_dwell = round(dwell_sum / dwell_count, 2) if dwell_count else 0.0
        window_start = window_end - self.window if window_end else None

        features = {
            self.entity_field: entity_id,
            "window_minutes": self.window_minutes,
            "window_start_ts": window_start,
            "window_end_ts": window_end,
            "impressions": impressions,
            "clicks": clicks,
            "conversions": conversions,
            "ctr": ctr,
            f"distinct_{self.distinct_field.replace('_id', 's')}": len(distinct),
            "avg_dwell_ms": avg_dwell,
        }
        if self.track_sessions:
            features["distinct_sessions"] = len(sessions)
        return features
