
import numpy as np
import datetime as dt

# user data
COUNTRIES = ["VN", "CN", "SG", "US", "ID", "JP", "CA"]
AGE_BUCKETS = ["13-17", "18-24", "25-34", "35-44", "45-54", "55+"]
GENDERS = ["male", "female", "unknown"]
DEVICE_TYPES = ["mobile", "desktop", "tablet"]
BASELINE_DEVICE_USAGES = [0.62, 0.28, 0.10]
USER_SEGMENTS = ["new", "casual", "active", "power", "dormant"]

# ad data
AD_CATEGORIES = ["shopping", "gaming", "finance", "travel", "food", "other"]
AD_FORMATS = ["banner", "image", "video", "story"]
BID_TYPES = ["cpc", "cpm"] # How advertiser pays: cost per click (cpc, when someone clicks) or cost per mile (cost per 1000 views)
PLACEMENTS = ["feed" "sidebar", "search", "video_preroll"]
DEVICE_ALIASES = {
    "mobile": ["mobile", "Mobile", "iphone", "samsung phone"],
    "desktop": ["desktop", "Desktop", "web", "pc"],
    "tablet": ["tablet", "Tablet", "ipad"]
}
EVENT_TYPES = ["impression", "click", "conversion"]

def category_weights(top_ratio: float) -> np.ndarray:
    num_categories  = len(AD_CATEGORIES)
    base = np.full(num_categories, (1 - top_ratio) / (num_categories - 3))
    base[:3] = top_ratio / 3
    return base / base.sum()

def zipf_weights(n: int, zipf_s: float, rng: np.random.Generator) -> np.ndarray:
    ranks = np.arange(1, n + 1)
    weights = 1.0 / np.power(ranks, zipf_s)
    rng.shuffle(weights)
    return weights / weights.sum()

def drift_progress(day: dt.date, start: dt.date, end: dt.date, mode: str) -> float:
    if day < start:
        return 0.0

    if mode == "abrupt":
        return 1.0

    span = max((end - start).days, 1)
    return float(min((day - start).days / span, 1.0))