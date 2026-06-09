"""
pipelines/curated_to_consumption/temp_mva_bus.py
-------------------------------------------------
3-hour moving averages of thermal variables for BUS load profile.
(from CE_ST_LF__Feature_definitions.xlsx — Lag & Moving Averages category)

Features produced:
  WA_Temp_3h_mva
  WA_Wind_Chill_3h_mva
  WA_Heat_Index_3h_mva

Source: consumption/weather_weighted_wr_bus
Depends on: weather_weighted_wr_bus

Grain:   HOURLY  |  Profile: BUS  |  Refresh: Daily 02:00 UTC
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

MVA_COLS   = ["WA_Temp", "WA_Wind_Chill", "WA_Heat_Index"]
MVA_WINDOW = 3


class TempMVA_BUS(BaseFeatureSet):
    name = "temp_mva_bus"
    load_profiles = ("BUS",)

    def read_source(self, start: str, end: str) -> pd.DataFrame:
        # Need 3 hours of warm-up
        warm_start = (pd.Timestamp(start) - pd.Timedelta(hours=4)).strftime("%Y-%m-%d")
        return read_parquet("consumption/weather_weighted_wr_bus",
                            start=warm_start, end=end)

    def transform(self, df: pd.DataFrame) -> pd.DataFrame:
        if df.empty:
            return pd.DataFrame()

        df = df.copy()
        df["obs_ts"] = pd.to_datetime(df["obs_ts"])
        df = filter_load_profiles(df, self.load_profiles, context=self.name)
        if df.empty:
            return pd.DataFrame()
        grp_cols = [LOAD_PROFILE_COL, "weather_zone"]
        df = df.sort_values(grp_cols + ["obs_ts"])

        for col in MVA_COLS:
            if col not in df.columns:
                logger.warning(f"  Column '{col}' not found — skipping")
                continue
            out_col = f"{col}_{MVA_WINDOW}h_mva"
            fn = lambda s: s.rolling(MVA_WINDOW, min_periods=MVA_WINDOW).mean().round(3)
            df[out_col] = df.groupby(grp_cols)[col].transform(fn)

        mva_cols  = [c for c in df.columns if "3h_mva" in c]
        keep_cols = [LOAD_PROFILE_COL, "weather_zone", "obs_ts"] + mva_cols
        return df[keep_cols]

    def validate(self, df: pd.DataFrame) -> list:
        expected = ["WA_Temp_3h_mva", "WA_Wind_Chill_3h_mva", "WA_Heat_Index_3h_mva"]
        return [f"Missing {c}" for c in expected if c not in df.columns]
