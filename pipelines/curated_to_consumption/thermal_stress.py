"""
pipelines/curated_to_consumption/thermal_stress.py
---------------------------------------------------
Heating and Cooling Degree Day features for BUS load profile.
(from CE_ST_LF__Feature_definitions.xlsx — Thermal Stress category)

Features produced:
  HDD = max(0, 45 - WA_Temp)    Heating Degree Day, base 45°F
  CDD = max(0, WA_Temp - 65)    Cooling Degree Day, base 65°F

Source: consumption/weather_weighted_wr_bus
Depends on: weather_weighted_wr_bus

Grain:   HOURLY  |  Profile: BUS  |  Refresh: Daily 02:00 UTC
"""

from __future__ import annotations
import logging

import numpy as np
import pandas as pd

from pipelines.curated_to_consumption.base_feature_set import BaseFeatureSet
from pipelines.curated_to_consumption.profile_grain import (
    LOAD_PROFILE_COL,
    filter_load_profiles,
)
from feature_store.utils.adls import read_parquet

logger = logging.getLogger(__name__)

HDD_BASE = 45.0   # °F
CDD_BASE = 65.0   # °F


class ThermalStressSet(BaseFeatureSet):
    name = "thermal_stress"
    load_profiles = ("BUS",)

    def read_source(self, start: str, end: str) -> pd.DataFrame:
        return read_parquet("consumption/weather_weighted_wr_bus",
                            start=start, end=end)

    def transform(self, df: pd.DataFrame) -> pd.DataFrame:
        if df.empty:
            return pd.DataFrame()

        df = df.copy()
        df["obs_ts"] = pd.to_datetime(df["obs_ts"])
        df = filter_load_profiles(df, self.load_profiles, context=self.name)
        if df.empty:
            return pd.DataFrame()

        if "WA_Temp" not in df.columns:
            raise ValueError("WA_Temp not found in weather_weighted_wr_bus — "
                             "ensure that feature set is materialised first.")

        df["HDD"] = np.maximum(0, HDD_BASE - df["WA_Temp"]).round(3)
        df["CDD"] = np.maximum(0, df["WA_Temp"] - CDD_BASE).round(3)

        keep_cols = (
            [LOAD_PROFILE_COL, "weather_zone", "obs_ts"]
            + ["HDD", "CDD"]
        )
        return df[keep_cols]

    def validate(self, df: pd.DataFrame) -> list:
        return [f"Missing {c}" for c in ["HDD", "CDD"] if c not in df.columns]
