"""
pipelines/curated_to_consumption/nonlinear_weather.py
------------------------------------------------------
Non-linear weather interaction features for WR/BUS load profiles.
(from CE_ST_LF__Feature_definitions.xlsx — Non-linear Weather Features category)

Features produced:
  Temp_Squared         = WA_Temp²
  Temp_Interaction_Sin = WA_Temp × HE_sin
  Temp_Interaction_Cos = WA_Temp × HE_cos

Sources:
  consumption/weather_weighted_wr_bus  (WA_Temp)
  consumption/cyclic_features          (HE_sin, HE_cos)

Depends on: weather_weighted_wr_bus AND cyclic_features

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


class NonlinearWeatherSet(BaseFeatureSet):
    name = "nonlinear_weather"
    load_profiles = ("WR", "BUS")

    def read_source(self, start: str, end: str) -> tuple:
        wx  = read_parquet("consumption/weather_weighted_wr_bus",
                           start=start, end=end)
        cyc = read_parquet("consumption/cyclic_features",
                           start=start, end=end)
        return wx, cyc

    def transform(self, source: tuple) -> pd.DataFrame:
        wx, cyc = source
        if wx.empty or cyc.empty:
            return pd.DataFrame()

        wx["obs_ts"]  = pd.to_datetime(wx["obs_ts"])
        cyc["obs_ts"] = pd.to_datetime(cyc["obs_ts"])
        wx = filter_load_profiles(wx, self.load_profiles, context=self.name)
        if wx.empty:
            return pd.DataFrame()

        # Join on obs_ts only (cyclic features have no weather_zone dimension)
        df = wx.merge(
            cyc[["obs_ts", "HE_sin", "HE_cos"]],
            on="obs_ts",
            how="left",
        )

        if "WA_Temp" not in df.columns:
            raise ValueError("WA_Temp not found — ensure weather_weighted_wr_bus "
                             "is materialised first.")
        if "HE_sin" not in df.columns:
            raise ValueError("HE_sin not found — ensure cyclic_features "
                             "is materialised first.")

        df["Temp_Squared"]         = (df["WA_Temp"] ** 2).round(3)
        df["Temp_Interaction_Sin"] = (df["WA_Temp"] * df["HE_sin"]).round(3)
        df["Temp_Interaction_Cos"] = (df["WA_Temp"] * df["HE_cos"]).round(3)

        keep_cols = (
            [LOAD_PROFILE_COL, "weather_zone", "obs_ts"]
            + ["Temp_Squared", "Temp_Interaction_Sin", "Temp_Interaction_Cos"]
        )
        return df[keep_cols]

    def validate(self, df: pd.DataFrame) -> list:
        expected = ["Temp_Squared", "Temp_Interaction_Sin", "Temp_Interaction_Cos"]
        return [f"Missing {c}" for c in expected if c not in df.columns]
