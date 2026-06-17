
"""Use to generate the user and ad interactions events:
Each impression flows through a flow: impression -> (maybe) click -> (maybe) conversion
"""

from src.config import GeneratorConfig
from typing import Optional

import datetime as dt
import numpy as np
import pandas as pd

from src.ingestion.generator.common import (
    AD_CATEGORIES,
    DEVICE_ALIASES,
    PLACEMENTS,
    zipf_weights)
from src.ingestion.generator.drift import DriftEngine, DayParams


class InterationSimulator:
    def __init__(
        self,
        cfg: GeneratorConfig,
        rng: np.random.Generator,
        users: pd.DataFrame,
        ads: pd.DataFrame,
        popularity: np.ndarray,
    ):
        self.cfg = cfg
        self.rng = rng
        self.drift_engine = DriftEngine(cfg)

        self._baseline_category_probs = self.drift_engine.get_baseline_category()

        # users
        self.user_ids = users["user_id"].to_numpy()
        self.user_country = users["country"].to_numpy()
        self.user_weights = zipf_weights(len(users), cfg.user_activity_zipf_s, rng)

        # ads
        self.popularity = popularity
        self.ad_ids = ads["ad_id"].to_numpy()
        self.ad_bid = ads["bid_price"].to_numpy()
        cat_to_idx = {c: i for i, c in enumerate(AD_CATEGORIES)}
        self.ad_cat_idx = ads["category"].map(cat_to_idx).to_numpy()

        # interaction
        self._counter = 0

    def _ad_day_weight(self, drift_param: DayParams) -> np.ndarray:
        ratio = drift_param.category_probs / self._baseline_category_probs
        weight = self.popularity * ratio[self.ad_cat_idx]
        return weight / weight.sum()

    def simulate_interactions_per_day(
        self,
        day: dt.date,
        num_interactions: int,
        minute_offsets: Optional[np.ndarray] = None , # will not be none in case of streaming
    ) -> pd.DataFrame:
        cfg, rng = self.cfg, self.rng
        drift_params_for_day = self.drift_engine.params_for_day(day)
        if num_interactions == 0:
            return pd.DataFrame()

        ad_day_weight = self._ad_day_weight(drift_params_for_day)
        ad_pick = rng.choice(len(self.ad_ids), size=num_interactions, p=ad_day_weight)
        user_pick = rng.choice(len(self.user_ids), size=num_interactions, p = self.user_weights)

        # Slot the position with rank bias
        position = rng.choice(5, size=num_interactions, p = [0.4, 0.25, 0.18, 0.11, 0.06])

        base_time = dt.datetime.combine(day, dt.time())
        if minute_offsets is not None:
            event_ts = np.array(
                [base_time + dt.timedelta(minutes=float(m)) for m in minute_offsets],
            )
        else:
            secs = rng.integers(0, 86400, size=num_interactions)
            event_ts = np.array(
                [base_time + dt.timedelta(seconds=int(s)) for s in secs],
            )
        device_type = rng.choice(
            drift_params_for_day.device_types,
            size=num_interactions,
            p=drift_params_for_day.device_probs)

        ctr = cfg.base_ctr * drift_params_for_day.ctr_multiplier * np.power(cfg.ctr_position_decay, position)
        clicked = rng.random(num_interactions) < ctr
        converted = clicked & (rng.random(num_interactions) < cfg.base_cvr)

        return self._build_rows(
            day=day,
            ad_pick=ad_pick,
            user_pick=user_pick,
            position=position,
            event_ts=event_ts,
            device_type=device_type,
            clicked=clicked,
            converted=converted,
        )
    def _next_interaction_id(self, k: int) -> np.ndarray:
        ids = np.char.add("I", (np.arange(self._counter, self._counter + k)).astype(str))
        self._counter += k

        return ids

    @staticmethod
    def _expand_funnel(clicked: np.ndarray, converted: np.ndarray, n: int) -> tuple[np.ndarray, np.ndarray]:
        # expand the impressions/click/conversions to event type

        all_idx = np.arange(n)
        click_rows = all_idx[clicked]
        converted_rows = all_idx[converted]

        idx = np.concatenate((all_idx, click_rows, converted_rows))

        event_type = np.concatenate([
            np.full(n, "impression"),
            np.full(len(click_rows), "click"),
            np.full(len(converted_rows), "conversion"),
        ])

        return idx, event_type
    def _event_timestamps(self, event_ts: np.ndarray, idx: np.ndarray, event_type: np.ndarray) -> np.ndarray:
        rng = self.rng
        m = len(idx)
        cur_time_stamp = np.array(event_ts)[idx]
        delay = np.where(event_type == "impression", 0, rng.integers(1, 120, size=m))
        delay = np.where(event_type == "conversion", rng.integers(60, 1800, size=m), delay)

        return np.array([t + dt.timedelta(seconds=int(d)) for t, d in zip(cur_time_stamp, delay)])
    def _build_rows(self,
        day: dt.date,
        ad_pick: np.ndarray,
        user_pick: np.ndarray,
        position: np.ndarray,
        event_ts: np.ndarray,
        device_type: np.ndarray,
        clicked: np.ndarray,
        converted: np.ndarray) -> pd.DataFrame:

        rng = self.rng
        idx, event_type = self._expand_funnel(clicked, converted, len(ad_pick))
        m = len(idx)
        event_timestamp = self._event_timestamps(event_ts, idx, event_type)

        session_pool = max(len(self.user_ids) // 4, 1)
        session_id = np.char.add("S", rng.integers(0, session_pool, size=m).astype(str))

        df = pd.DataFrame(
            {
                "interaction_id": self._next_interaction_id(m),
                "event_timestamp": event_timestamp,
                "user_id": self.user_ids[user_pick[idx]],
                "ad_id": self.ad_ids[ad_pick[idx]],
                "event_type": event_type,
                "session_id": session_id,
                "device_type": device_type[idx],
                "country": self.user_country[user_pick[idx]],
                "context_category": np.array(AD_CATEGORIES)[self.ad_cat_idx[ad_pick[idx]]],
                "slot_position": position[idx],
                "bid_price": np.round(self.ad_bid[ad_pick[idx]], 4)
            }
        )

        # For simplicity, assume the cost per click (CPC), CPM will be counted as 0
        df["cost"] = np.where(df["event_type"] == "click", df["bid_price"], 0.0)

        self._apply_late_arrivals(df, event_timestamp)
        self._apply_schema_evolution(df, day)

        return self._inject_quality_noise(df)

    def _inject_quality_noise(self, df: pd.DataFrame) -> pd.DataFrame:
        cfg, rng = self.cfg, self.rng
        m = len(df)

        # apply null to some columns
        for col in ["device_type", "context_category", "slot_position"]:
            mask = rng.random(m) < cfg.missing_value_rate
            df.loc[mask, col] = None


        # apply different alias for device
        fmt_mask = rng.random(m) < cfg.inconsistent_format_rate
        if fmt_mask.any():
            def _alias(v):
                base = str(v).lower()
                if base in DEVICE_ALIASES:
                    return rng.choice(DEVICE_ALIASES[base])

                return v

            df.loc[fmt_mask, "device_type"] = df.loc[fmt_mask, "device_type"].map(_alias)

        return df
    # Apply the new schema after the date change
    def _apply_schema_evolution(self, df: pd.DataFrame, day: dt.date) -> None:
        rng = self.rng
        m = len(df)
        if day >= self.cfg.schema_change_date:
            df["placement"] = pd.array(rng.choice(PLACEMENTS, size=m), dtype="string")
            df["dwell_time_ms"] = np.where(
                df["event_type"] == "impression",
                rng.integers(200, 8000, size=m),
                rng.integers(500, 30000, size=m)
            ).astype("float64")
            df["creative_variant"] = pd.array(rng.choice(["A", "B", "C"], size=m), dtype="string")
        else:
            df["placement"] = pd.array([pd.NA] * m, dtype="string")
            df["dwell_time_ms"] = np.full(m, np.nan, dtype="float64")
            df["creative_variant"] = pd.array([pd.NA] * m, dtype="string")



    # in real production, event might come late to the data warehouse
    def _apply_late_arrivals(self, df: pd.DataFrame, event_timestamp: np.ndarray) -> None:
        cfg, rng = self.cfg, self.rng
        m = len(df)
        # event_timestamp: when event happens
        # created_ts: when event arrives at our data-warehouse

        df["created_ts"] = df["event_timestamp"]
        late_mask = rng.random(m) < cfg.late_arrival_rate
        low, high = cfg.late_delay_min_max
        late_delay = rng.integers(low, high + 1, size=m)

        df.loc[late_mask, "created_ts"] = [
            t + dt.timedelta(minutes=int(d))
            for t, d, lm in zip(event_timestamp, late_delay, late_mask)
            if lm
        ]

# Duplicate some rows in the df
def add_duplicates(df: pd.DataFrame, rate: float, rng: np.random.Generator) -> pd.DataFrame:
    if rate <= 0 or df.empty:
        return df

    n_dup = int(len(df) * rate)
    if n_dup == 0:
        return df

    dup_idx = rng.integers(0, len(df), size=n_dup)
    dups = df.iloc[dup_idx].copy()
    return pd.concat([df, dups], ignore_index=True)
