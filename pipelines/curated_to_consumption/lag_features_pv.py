"""
pipelines/curated_to_consumption/lag_features_pv.py
----------------------------------------------------
PV export load lag features (from CE_ST_LF__Feature_definitions.xlsx):
  lag_1  = PV export load 1 hour prior
  lag_2  = PV export load 2 hours prior
  lag_6  = PV export load 6 hours prior
  lag_24 = PV export load 24 hours prior

Source: curated/meter_readings — Export_HourlykWh summed per
(load_profile, weather_zone, obs_ts).
Fallback to meter_read_kwh if Export_HourlykWh is not present.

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

LAGS = [1, 2, 6, 24]


class LoadLagsPV(BaseFeatureSet):
    name = "load_lags_pv"
    load_profiles = ("PV",)

    def read_source(self, start: str, end: str) -> pd.DataFrame:
        # Need warm-up history for lag_24
        warm_start = (pd.Timestamp(start) - pd.Timedelta(hours=25)).strftime("%Y-%m-%d")
        return read_parquet("curated/meter_readings", start=warm_start, end=end)

    def transform(self, df: pd.DataFrame) -> pd.DataFrame:
        if df.empty:
            return pd.DataFrame()

        df = df.copy()
        df["obs_ts"] = pd.to_datetime(df["obs_ts"])
        df = filter_load_profiles(df, self.load_profiles, context=self.name)
        if df.empty:
            return pd.DataFrame()

        # Use Export_HourlykWh as PV load; fall back to meter_read_kwh
        load_col = "Export_HourlykWh" if "Export_HourlykWh" in df.columns else "meter_read_kwh"

        load = (
            df.groupby([LOAD_PROFILE_COL, "weather_zone", "obs_ts"])[load_col]
            .sum()
            .reset_index()
            .rename(columns={load_col: "Load"})
            .sort_values([LOAD_PROFILE_COL, "weather_zone", "obs_ts"])
        )

        for lag in LAGS:
            load[f"lag_{lag}"] = (
                load.groupby([LOAD_PROFILE_COL, "weather_zone"])["Load"]
                .transform(lambda s: s.shift(lag))
            )

        return load.drop(columns=["Load"])

    def validate(self, df: pd.DataFrame) -> list:
        return [f"Missing lag_{lag}" for lag in LAGS if f"lag_{lag}" not in df.columns]
