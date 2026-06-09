"""
pipelines/curated_to_consumption/delayed_mva_pv.py
---------------------------------------------------
4-hour moving average with 2-hour delay for PV load profile.
(from CE_ST_LF__Feature_definitions.xlsx — Lag & Moving Averages category)

Formula: shift(2).rolling(4).mean()
  — shifts the series 2 hours into the past, then takes a 4-hour window mean.
  — prevents lookahead leakage in PV generation models.

Features produced (11 total):
  WA_Temp_ma4_delay2, WA_Dew_Point_ma4_delay2, WA_Heat_Index_ma4_delay2,
  WA_Wind_Chill_ma4_delay2, WA_Precip_ma4_delay2, WA_Cloud_Cover_ma4_delay2,
  WA_RH_ma4_delay2, WA_Wind_Dir_ma4_delay2, WA_Wind_Speed_ma4_delay2,
  WA_Cloudy_Sky_GHI_ma4_delay2, WA_Clear_Sky_GHI_ma4_delay2

Source: consumption/weather_weighted_pv
Depends on: weather_weighted_pv

Grain:   HOURLY  |  Profile: PV  |  Refresh: Daily 02:00 UTC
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

SOURCE_VARS = [
    "Temp", "Dew_Point", "Heat_Index", "Wind_Chill", "Precip",
    "Cloud_Cover", "RH", "Wind_Dir", "Wind_Speed",
    "Cloudy_Sky_GHI", "Clear_Sky_GHI",
]
DELAY  = 2
WINDOW = 4


class DelayedMVA_PV(BaseFeatureSet):
    name = "delayed_mva_pv"
    load_profiles = ("PV",)

    def read_source(self, start: str, end: str) -> pd.DataFrame:
        # Need (DELAY + WINDOW) hours of warm-up
        warm_start = (
            pd.Timestamp(start) - pd.Timedelta(hours=DELAY + WINDOW + 1)
        ).strftime("%Y-%m-%d")
        return read_parquet("consumption/weather_weighted_pv",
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

        for var in SOURCE_VARS:
            src_col = f"WA_{var}"
            out_col = f"{src_col}_ma4_delay2"
            if src_col not in df.columns:
                logger.debug(f"  Source column '{src_col}' not found — skipping")
                continue
            fn = lambda s: (
                s.shift(DELAY)
                .rolling(WINDOW, min_periods=WINDOW)
                .mean()
                .round(3)
            )
            df[out_col] = df.groupby(grp_cols)[src_col].transform(fn)

        delay_cols = [c for c in df.columns if "ma4_delay2" in c]
        keep_cols  = [LOAD_PROFILE_COL, "weather_zone", "obs_ts"] + delay_cols
        return df[keep_cols]

    def validate(self, df: pd.DataFrame) -> list:
        # At minimum expect the temperature delayed MVA
        expected = ["WA_Temp_ma4_delay2"]
        return [f"Missing {c}" for c in expected if c not in df.columns]
