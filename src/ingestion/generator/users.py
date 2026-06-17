from __future__ import annotations

import datetime as dt

import pandas as pd
import numpy as np
from src.config import GeneratorConfig

from .common import (
    COUNTRIES,
    AGE_BUCKETS,
    BASELINE_DEVICE_USAGES,
    GENDERS,
    DEVICE_TYPES,
    USER_SEGMENTS,
    AD_CATEGORIES
)

def generate_users(cfg: GeneratorConfig, rng: np.random.Generator) -> pd.DataFrame:
    num_users = cfg.n_users

    user_ids = np.array([f"U{idx:08d}" for idx in range (num_users)])

    top_countries = list(dict.fromkeys(cfg.geo_skew_top_countries))
    top_valid_countries = [country for country in top_countries if country in COUNTRIES]
    if not top_valid_countries:
        countries_pool = COUNTRIES
        probs = np.full(len(countries_pool), 1 / len(COUNTRIES))
    else:
        other_countries = [country for country in COUNTRIES if country not in top_valid_countries]
        if not other_countries:
            countries_pool = top_valid_countries
            probs = np.full(len(top_valid_countries), 1 / len(top_valid_countries))
        else:
            p_top = cfg.geo_skew_ratio / len(top_valid_countries)
            p_other =  (1 - cfg.geo_skew_ratio) / len(other_countries)
            countries_pool = top_valid_countries + other_countries
            probs = np.array([p_top] * len(top_valid_countries) + [p_other] * len(other_countries))
    countries = rng.choice(countries_pool, size=num_users, p=probs / probs.sum())

    earliest = cfg.start_date - dt.timedelta(days = 365)
    span_days = (cfg.end_date - earliest).days
    signup_offsets = rng.integers(low=0, high=span_days, size=num_users)
    signup_dates = [earliest + dt.timedelta(days=int(o)) for o in signup_offsets]
    signup_ts = [
        dt.datetime.combine(d, dt.time())
        + dt.timedelta(seconds=int(rng.integers(0, 86400)))
        for d in signup_dates
    ]
    df = pd.DataFrame(
        {
            "user_id": user_ids,
            "signup_ts": signup_ts,
            "country": countries,
            "age_bucket": rng.choice(
                AGE_BUCKETS, size = num_users, p = [0.05, 0.22, 0.30, 0.2, 0.13, 0.1]
            ),
            "gender": rng.choice(GENDERS, size=  num_users, p = [0.47, 0.47, 0.06]),
            "device_primary": rng.choice(DEVICE_TYPES, size= num_users, p=BASELINE_DEVICE_USAGES),
            "primary_interest": rng.choice(AD_CATEGORIES, size=num_users),
            "segment": rng.choice(USER_SEGMENTS, size=num_users, p=[0.18, 0.34, 0.28, 0.08, 0.12]),
            "is_premium": rng.random(num_users) < 0.15
        }
    )
    df["created_ts"] = pd.Timestamp(dt.datetime.now()).floor("s")

    return df
