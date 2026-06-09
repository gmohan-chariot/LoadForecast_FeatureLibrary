"""
pipelines/curated_to_consumption/growth_tracking.py
----------------------------------------------------
Long-run load growth features for WR/BUS load profiles.
(from CE_ST_LF__Feature_definitions.xlsx — Growth Tracking category)

Features produced:
  hours_since_epoch  = continuous integer hour counter from 2015-01-01 00:00 UTC
                       captures long-run load growth trend
  Active_premises    = count of distinct active meter IDs in the weather zone
                       at each obs_ts

Source: curated/meter_readings

Grain:   HOURLY  |  Profile: WR, BUS  |  Refresh: Daily 02:00 UTC
"""

from __future__ import annotations
import logging

import pandas as pd

from pipelines.curated_to_consumption.base_feature_set import BaseFeatureSet
from pipelines.curated_to_consumption.profile_grain import (
    LOAD_PROFILE_COL,
    filter_load_profiles,
)
from feature_store.utils.adls import read_parquet

logger = logging.getLogger(__name__)

EPOCH = pd.Timestamp("2015-01-01 00:00:00", tz="UTC")


class GrowthTrackingSet(BaseFeatureSet):
    name = "growth_tracking"
    load_profiles = ("WR", "BUS")

    def read_source(self, start: str, end: str) -> pd.DataFrame:
        return read_parquet("curated/meter_readings", start=start, end=end)

    def transform(self, df: pd.DataFrame) -> pd.DataFrame:
        if df.empty:
            return pd.DataFrame()

        df = df.copy()
        df["obs_ts"] = pd.to_datetime(df["obs_ts"])
        df = filter_load_profiles(df, self.load_profiles, context=self.name)
        if df.empty:
            return pd.DataFrame()

        # Active premises: distinct meter count per (load_profile, weather_zone, obs_ts)
        active = (
            df.groupby([LOAD_PROFILE_COL, "weather_zone", "obs_ts"])["meter_id"]
            .nunique()
            .reset_index()
            .rename(columns={"meter_id": "Active_premises"})
        )

        # Hours since epoch
        # Make obs_ts timezone-aware (UTC) for subtraction from EPOCH
        active["_ts_utc"] = active["obs_ts"].dt.tz_localize("UTC")
        active["hours_since_epoch"] = (
            (active["_ts_utc"] - EPOCH).dt.total_seconds() / 3600
        ).astype(int)

        return active[[LOAD_PROFILE_COL, "weather_zone", "obs_ts", "hours_since_epoch", "Active_premises"]]

    def validate(self, df: pd.DataFrame) -> list:
        expected = ["hours_since_epoch", "Active_premises"]
        return [f"Missing {c}" for c in expected if c not in df.columns]
