
import datetime as dt

import pandas as pd
import numpy as np

from src.config import GeneratorConfig


from .common import (
    AD_CATEGORIES,
    AD_FORMATS,
    BID_TYPES,
    AGE_BUCKETS,
    GENDERS,
    category_weights,
    zipf_weights
)

def generate_ads(cfg: GeneratorConfig, rng: np.random.Generator) -> tuple[pd.DataFrame, np.ndarray]:
    num_ads = cfg.n_ads

    ad_ids = np.array([f"A{idx:08d}" for idx in range (num_ads)])
    cat_probs = category_weights(cfg.category_skew_ratio)
    categories = rng.choice(AD_CATEGORIES, size=num_ads, p=cat_probs)

    n_campaigns = max(num_ads // 20, 1)
    n_advertisers = max(num_ads // 100, 1)

    created_dates = [
        cfg.start_date - dt.timedelta(days=int(rng.integers(0, 200)))
        for _ in range(num_ads)
    ]

    df = pd.DataFrame(
        {
            "ad_id": ad_ids,
            "campaign_id": [f"CAMP{rng.integers(0, n_campaigns):08d}" for _ in range (num_ads)],
            "advertiser_id": [f"ADV{rng.integers(0, n_advertisers):08d}" for _ in range (num_ads)],
            "category": categories,
            "ad_format": rng.choice(AD_FORMATS, size=num_ads, p = [0.4, 0.3, 0.2, 0.1]),
            "bid_type": rng.choice(BID_TYPES, size=num_ads,p=[0.7, 0.3]),
            "bid_price": np.round(rng.gamma(2.0, 0.25, size=  num_ads) + 0.05, 4),
            "target_age_bucket": rng.choice(AGE_BUCKETS + ["all"], size = num_ads),
            "target_gender": rng.choice(GENDERS + ["all"], size = num_ads, p=[0.2, 0.2, 0.05, 0.55]),
            "created_ts": [dt.datetime.combine(d, dt.time(9, 0)) for d in created_dates],
            "is_active": rng.random(num_ads) < 0.85,
        }
    )

    popularity = zipf_weights(num_ads, cfg.ad_popularity_zipf_s, rng)
    return df, popularity