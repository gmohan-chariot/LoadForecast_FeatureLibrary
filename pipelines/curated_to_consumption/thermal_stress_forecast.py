from __future__ import annotations

import numpy as np
import pandas as pd

from feature_store.utils.adls import read_parquet
from pipelines.curated_to_consumption.base_feature_set import BaseFeatureSet
from pipelines.curated_to_consumption.profile_grain import (
    LOAD_PROFILE_COL,
    filter_load_profiles,
)

HDD_BASE = 45.0
CDD_BASE = 65.0


class ThermalStressForecastSet(BaseFeatureSet):
    name = "thermal_stress_forecast"
    load_profiles = ("BUS",)

    def read_source(self, start: str, end: str) -> pd.DataFrame:
        return read_parquet("consumption/weather_weighted_wr_bus_forecast", start=start, end=end)

    def transform(self, df: pd.DataFrame) -> pd.DataFrame:
        if df.empty:
            return pd.DataFrame()
        df = df.copy()
        df["obs_ts"] = pd.to_datetime(df["obs_ts"])
        df = filter_load_profiles(df, self.load_profiles, context=self.name)
        if df.empty:
            return pd.DataFrame()
        if "WA_Temp_fcst" not in df.columns:
            raise ValueError("WA_Temp_fcst not found in weather_weighted_wr_bus_forecast.")
        df["HDD_fcst"] = np.maximum(0, HDD_BASE - df["WA_Temp_fcst"]).round(3)
        df["CDD_fcst"] = np.maximum(0, df["WA_Temp_fcst"] - CDD_BASE).round(3)
        return df[[LOAD_PROFILE_COL, "weather_zone", "obs_ts", "HDD_fcst", "CDD_fcst"]]
