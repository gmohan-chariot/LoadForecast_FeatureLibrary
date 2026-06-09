from __future__ import annotations

import pandas as pd

from feature_store.utils.adls import read_parquet
from pipelines.curated_to_consumption.base_feature_set import BaseFeatureSet
from pipelines.curated_to_consumption.profile_grain import (
    LOAD_PROFILE_COL,
    filter_load_profiles,
)

SOURCE_COLS = [
    "WA_Temp_fcst", "WA_Dew_Point_fcst", "WA_Heat_Index_fcst", "WA_Wind_Chill_fcst",
    "WA_Precip_fcst", "WA_Cloud_Cover_fcst", "WA_RH_fcst", "WA_Wind_Dir_fcst",
    "WA_Wind_Speed_fcst", "WA_Cloudy_Sky_GHI_fcst", "WA_Clear_Sky_GHI_fcst",
]
DELAY = 2
WINDOW = 4


class DelayedMVA_PV_Forecast(BaseFeatureSet):
    name = "delayed_mva_pv_forecast"
    load_profiles = ("PV",)

    def read_source(self, start: str, end: str) -> pd.DataFrame:
        warm_start = (pd.Timestamp(start) - pd.Timedelta(hours=DELAY + WINDOW + 1)).strftime("%Y-%m-%d")
        return read_parquet("consumption/weather_weighted_pv_forecast", start=warm_start, end=end)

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
        for col in SOURCE_COLS:
            if col not in df.columns:
                continue
            df[f"{col}_ma4_delay2"] = df.groupby(grp_cols)[col].transform(
                lambda s: s.shift(DELAY).rolling(WINDOW, min_periods=WINDOW).mean().round(3)
            )
        keep = [c for c in df.columns if "ma4_delay2" in c]
        return df[[LOAD_PROFILE_COL, "weather_zone", "obs_ts"] + keep]
