"""
pipelines/curated_to_consumption/temp_lags.py
----------------------------------------------
Temperature and thermal lag features (from CE_ST_LF__Feature_definitions.xlsx):

  WR/BUS: WA_Temp_lag_1h … WA_Temp_lag_6h
  BUS:    WA_Wind_Chill_lag_1h … WA_Wind_Chill_lag_6h
  BUS:    WA_Heat_Index_lag_1h … WA_Heat_Index_lag_6h

Source: consumption/weather_weighted_wr_bus
Depends on: weather_weighted_wr_bus being materialised first.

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

LAG_SPECS = {
    "WA_Temp":       range(1, 7),   # WR/BUS
    "WA_Wind_Chill": range(1, 7),   # BUS
    "WA_Heat_Index": range(1, 7),   # BUS
}


class TempLagsWRBUS(BaseFeatureSet):
    name = "temp_lags_wr_bus"
    load_profiles = ("WR", "BUS")

    def read_source(self, start: str, end: str) -> pd.DataFrame:
        # Need 6 hours of warm-up
        warm_start = (pd.Timestamp(start) - pd.Timedelta(hours=7)).strftime("%Y-%m-%d")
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

        for col, lags in LAG_SPECS.items():
            if col not in df.columns:
                logger.warning(f"  Source column '{col}' not found — skipping lags")
                continue
            for lag in lags:
                lag_name = f"{col}_lag_{lag}h"
                df[lag_name] = (
                    df.groupby(grp_cols)[col]
                    .transform(lambda s, l=lag: s.shift(l))
                )

        # Keep only index columns and lag columns
        lag_cols  = [c for c in df.columns if "_lag_" in c]
        keep_cols = [LOAD_PROFILE_COL, "weather_zone", "obs_ts"] + lag_cols
        return df[keep_cols]

    def validate(self, df: pd.DataFrame) -> list:
        expected = [f"WA_Temp_lag_{i}h" for i in range(1, 7)]
        return [f"Missing {c}" for c in expected if c not in df.columns]
