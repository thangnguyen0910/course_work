from __future__ import annotations
from src.config import GeneratorConfig
from .common import (
    category_weights,
    drift_progress,
    BASELINE_DEVICE_USAGES,
    AD_CATEGORIES,
    DEVICE_TYPES
)
from dataclasses import dataclass

import numpy as np
import datetime as dt

@dataclass
class DayParams:
    day: dt.date
    ctr_multiplier: float
    category_probs: np.ndarray
    device_types: list[str]
    device_probs: np.ndarray
    drift_fraction: float


class DriftEngine:
    def __init__(self, cfg: GeneratorConfig):
        self.cfg = cfg
        self._baseline_category = category_weights(cfg.category_skew_ratio)
        self._baseline_device = np.array(BASELINE_DEVICE_USAGES)

    def _target_category_probs(self):
        probs = np.array([self.cfg.category_shift.get(c, 0.0) for c in AD_CATEGORIES], dtype=float)
        if probs.sum() == 0:
            return self._baseline_category

        return probs / probs.sum()
    def params_for_day(self, day: dt.date) -> DayParams:
        cfg = self.cfg
        frac = 0

        if cfg.drift_enabled:
            frac = drift_progress(
                day, cfg.drift_start_date, cfg.end_date, cfg.drift_mode
            )

        # Drift in CTR (click-through rate)
        ctr_mult = 1.0
        if cfg.drift_ctr_decay:
            ctr_mult = 1.0 + frac * (cfg.ctr_decay_target_ratio - 1)


        # Drift in category of ads
        cat_probs = self._baseline_category
        if cfg.drift_category_shift:
            target = self._target_category_probs()
            cat_probs = (1 - frac) * self._baseline_category + frac * target
            cat_probs = cat_probs / cat_probs.sum()

        # A new device appears
        device_types = list(DEVICE_TYPES)
        device_probs = self._baseline_device.copy()
        if cfg.drift_new_device and frac > 0:
            new_share = frac * cfg.new_device_target_share
            device_probs *= (1 - new_share)
            device_types = device_types + [cfg.new_device_type]
            device_probs = np.append(device_probs, new_share)
            device_probs = device_probs / device_probs.sum()

        return DayParams(
            day=day,
            ctr_multiplier=ctr_mult,
            category_probs=cat_probs,
            device_types=device_types,
            device_probs=device_probs,
            drift_fraction=frac,
        )
    def get_baseline_category(self):
        return self._baseline_category

