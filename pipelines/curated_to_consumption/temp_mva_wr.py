"""
pipelines/curated_to_consumption/temp_mva_wr.py
------------------------------------------------
Temperature and wind speed moving averages for WR load profile.
(from CE_ST_LF__Feature_definitions.xlsx — Lag & Moving Averages category)

Features produced:
  WA_Temp_4h_mva,  WA_Temp_6h_mva,  WA_Temp_8h_mva,
  WA_Temp_12h_mva, WA_Temp_24h_mva, WA_Temp_48h_mva
  WA_Wind_Speed_4h_mva,  WA_Wind_Speed_6h_mva,  WA_Wind_Speed_8h_mva,
  WA_Wind_Speed_12h_mva, WA_Wind_Speed_24h_mva, WA_Wind_Speed_48h_mva

Source: consumption/weather_weighted_wr_bus
Depends on: weather_weighted_wr_bus

Grain:   HOURLY  |  Profile: WR  |  Refresh: Daily 02:00 UTC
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

MVA_WINDOWS = [4, 6, 8, 12, 24, 48]
MVA_COLS    = ["WA_Temp", "WA_Wind_Speed"]


class TempMVA_WR(BaseFeatureSet):
    name = "temp_mva_wr"
    load_profiles = ("WR",)

    def read_source(self, start: str, end: str) -> pd.DataFrame:
        # Need up to 48 h of warm-up for the longest window
        warm_start = (pd.Timestamp(start) - pd.Timedelta(hours=49)).strftime("%Y-%m-%d")
        return read_parquet("consumption/weather_weighted_wr_bus",
                            start=warm_start, end=end)

    def transform(self, df: pd.DataFrame) -> pd.DataFrame:
        if df.empty:
            return pd.DataFrame()

        df       = df.copy()
        df["obs_ts"] = pd.to_datetime(df["obs_ts"])
        df = filter_load_profiles(df, self.load_profiles, context=self.name)
        if df.empty:
            return pd.DataFrame()
        grp_cols = [LOAD_PROFILE_COL, "weather_zone"]
        df = df.sort_values(grp_cols + ["obs_ts"])

        for col in MVA_COLS:
            if col not in df.columns:
                logger.warning(f"  Column '{col}' not found — skipping MVA")
                continue
            for w in MVA_WINDOWS:
                out_col = f"{col}_{w}h_mva"
                fn = lambda s, w=w: s.rolling(w, min_periods=w).mean().round(3)
                df[out_col] = df.groupby(grp_cols)[col].transform(fn)

        mva_cols  = [c for c in df.columns if "_mva" in c]
        keep_cols = [LOAD_PROFILE_COL, "weather_zone", "obs_ts"] + mva_cols
        return df[keep_cols]

    def validate(self, df: pd.DataFrame) -> list:
        expected = [f"WA_Temp_{w}h_mva" for w in MVA_WINDOWS]
        return [f"Missing {c}" for c in expected if c not in df.columns]
