from __future__ import annotations

import pandas as pd

from feature_store.utils.adls import read_parquet
from pipelines.curated_to_consumption.base_feature_set import BaseFeatureSet
from pipelines.curated_to_consumption.profile_grain import (
    LOAD_PROFILE_COL,
    filter_load_profiles,
)

MVA_WINDOWS = [4, 6, 8, 12, 24, 48]
MVA_COLS = ["WA_Temp_fcst", "WA_Wind_Speed_fcst"]


class TempMVA_WR_Forecast(BaseFeatureSet):
    name = "temp_mva_wr_forecast"
    load_profiles = ("WR",)

    def read_source(self, start: str, end: str) -> pd.DataFrame:
        warm_start = (pd.Timestamp(start) - pd.Timedelta(hours=49)).strftime("%Y-%m-%d")
        return read_parquet("consumption/weather_weighted_wr_bus_forecast", start=warm_start, end=end)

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
                continue
            for w in MVA_WINDOWS:
                df[f"{col}_{w}h_mva"] = df.groupby(grp_cols)[col].transform(
                    lambda s, w=w: s.rolling(w, min_periods=w).mean().round(3)
                )
        keep = [c for c in df.columns if "_mva" in c]
        return df[[LOAD_PROFILE_COL, "weather_zone", "obs_ts"] + keep]
