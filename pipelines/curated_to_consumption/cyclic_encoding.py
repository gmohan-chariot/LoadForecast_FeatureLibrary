"""
pipelines/curated_to_consumption/cyclic_encoding.py
----------------------------------------------------
Cyclic time encoding features (from CE_ST_LF__Feature_definitions.xlsx).

Intermediate values computed (not stored):
  Hour    = obs_ts.hour  (0–23)
  Month   = obs_ts.month (1–12)
  Weekday = obs_ts.dayofweek (0=Mon … 6=Sun)
  DOY     = day of year (1–365/366)
  WOY     = ISO week of year (1–52/53)
  DOM     = day of month (1–31)

Encoded features (all are deterministic from obs_ts):
  HE_sin, HE_cos         sin/cos of hour_ending over 24
  Weekday_sin, _cos      sin/cos of weekday over 7
  Month_sin, _cos        sin/cos of month over 12
  DOY_sin, _cos          sin/cos of day-of-year over 365.25
  WOY_sin, _cos          sin/cos of ISO week over 52
  DOM_sin, _cos          sin/cos of day-of-month over 31

Grain:   HOURLY  |  Profile: WR, BUS, PV  |  Refresh: Daily 02:00 UTC
"""

from __future__ import annotations
import logging

import numpy as np
import pandas as pd

from pipelines.curated_to_consumption.base_feature_set import BaseFeatureSet

logger = logging.getLogger(__name__)


def _encode(series: pd.Series, period: float) -> tuple[pd.Series, pd.Series]:
    """Return (sin, cos) cyclic encoding for a numeric series with the given period."""
    angle = 2 * np.pi * series / period
    return np.sin(angle).round(6), np.cos(angle).round(6)


class CyclicFeaturesSet(BaseFeatureSet):
    name = "cyclic_features"

    def read_source(self, start: str, end: str) -> pd.DataFrame:
        """Generate hourly timestamp spine — no source data needed."""
        idx = pd.date_range(
            start=start,
            end=pd.Timestamp(end) + pd.Timedelta("23h"),
            freq="h",
        )
        return pd.DataFrame({"obs_ts": idx})

    def transform(self, df: pd.DataFrame) -> pd.DataFrame:
        df = df.copy()
        df["obs_ts"] = pd.to_datetime(df["obs_ts"])
        ts = df["obs_ts"]

        # Intermediate values (not stored)
        hour    = ts.dt.hour
        weekday = ts.dt.dayofweek
        month   = ts.dt.month
        doy     = ts.dt.dayofyear
        woy     = ts.dt.isocalendar().week.astype(int)
        dom     = ts.dt.day

        # Cyclic encoding
        df["HE_sin"],      df["HE_cos"]      = _encode(hour,    24)
        df["Weekday_sin"], df["Weekday_cos"]  = _encode(weekday,  7)
        df["Month_sin"],   df["Month_cos"]    = _encode(month,   12)
        df["DOY_sin"],     df["DOY_cos"]      = _encode(doy,   365.25)
        df["WOY_sin"],     df["WOY_cos"]      = _encode(woy,     52)
        df["DOM_sin"],     df["DOM_cos"]      = _encode(dom,     31)

        return df

    def validate(self, df: pd.DataFrame) -> list:
        required = [
            "HE_sin", "HE_cos", "Weekday_sin", "Weekday_cos",
            "Month_sin", "Month_cos", "DOY_sin", "DOY_cos",
            "WOY_sin", "WOY_cos", "DOM_sin", "DOM_cos",
        ]
        return [f"Missing {c}" for c in required if c not in df.columns]
