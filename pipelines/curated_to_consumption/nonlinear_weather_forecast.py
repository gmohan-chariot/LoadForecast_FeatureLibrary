from __future__ import annotations

import pandas as pd

from feature_store.utils.adls import read_parquet
from pipelines.curated_to_consumption.base_feature_set import BaseFeatureSet
from pipelines.curated_to_consumption.profile_grain import (
    LOAD_PROFILE_COL,
    filter_load_profiles,
)


class NonlinearWeatherForecastSet(BaseFeatureSet):
    name = "nonlinear_weather_forecast"
    load_profiles = ("WR", "BUS")

    def read_source(self, start: str, end: str) -> tuple:
        wx = read_parquet("consumption/weather_weighted_wr_bus_forecast", start=start, end=end)
        cyc = read_parquet("consumption/cyclic_features", start=start, end=end)
        return wx, cyc

    def transform(self, source: tuple) -> pd.DataFrame:
        wx, cyc = source
        if wx.empty or cyc.empty:
            return pd.DataFrame()
        wx["obs_ts"] = pd.to_datetime(wx["obs_ts"])
        cyc["obs_ts"] = pd.to_datetime(cyc["obs_ts"])
        wx = filter_load_profiles(wx, self.load_profiles, context=self.name)
        if wx.empty:
            return pd.DataFrame()
        df = wx.merge(cyc[["obs_ts", "HE_sin", "HE_cos"]], on="obs_ts", how="left")
        if "WA_Temp_fcst" not in df.columns:
            raise ValueError("WA_Temp_fcst not found in weather_weighted_wr_bus_forecast.")
        df["Temp_fcst_squared"] = (df["WA_Temp_fcst"] ** 2).round(3)
        df["Temp_fcst_interaction_sin"] = (df["WA_Temp_fcst"] * df["HE_sin"]).round(3)
        df["Temp_fcst_interaction_cos"] = (df["WA_Temp_fcst"] * df["HE_cos"]).round(3)
        return df[[LOAD_PROFILE_COL, "weather_zone", "obs_ts", "Temp_fcst_squared", "Temp_fcst_interaction_sin", "Temp_fcst_interaction_cos"]]
