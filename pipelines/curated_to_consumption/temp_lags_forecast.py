from __future__ import annotations

import logging

import pandas as pd

from feature_store.utils.adls import read_parquet
from pipelines.curated_to_consumption.base_feature_set import BaseFeatureSet
from pipelines.curated_to_consumption.profile_grain import (
    LOAD_PROFILE_COL,
    filter_load_profiles,
)

logger = logging.getLogger(__name__)

LAG_SPECS = {
    "WA_Temp_fcst": range(1, 7),
    "WA_Wind_Chill_fcst": range(1, 7),
    "WA_Heat_Index_fcst": range(1, 7),
}


class TempLagsWRBUSForecast(BaseFeatureSet):
    name = "temp_lags_wr_bus_forecast"
    load_profiles = ("WR", "BUS")

    def read_source(self, start: str, end: str) -> pd.DataFrame:
        warm_start = (pd.Timestamp(start) - pd.Timedelta(hours=7)).strftime("%Y-%m-%d")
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
        for col, lags in LAG_SPECS.items():
            if col not in df.columns:
                continue
            for lag in lags:
                df[f"{col}_lag_{lag}h"] = df.groupby(grp_cols)[col].transform(lambda s, l=lag: s.shift(l))
        lag_cols = [c for c in df.columns if "_lag_" in c]
        return df[[LOAD_PROFILE_COL, "weather_zone", "obs_ts"] + lag_cols]
