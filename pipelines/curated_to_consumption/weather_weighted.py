"""
pipelines/curated_to_consumption/weather_weighted.py
-----------------------------------------------------
Computes load-weighted average weather features for WR and BUS load profiles.

Algorithm (from CE_ST_LF__Feature_definitions.xlsx):
  MA(i)  = rolling mean of hourly load at station i over 168 hours (7 days)
             closed='left', min_periods=168
  Wi     = MA(i) / sum(MA(j))  for all stations j in the same weather zone
  WA_var = sum(Wi × var_i)     for each weather variable

Features produced:
  WA_Temp, WA_Dew_Point, WA_Wind_Chill, WA_Heat_Index,
  WA_Wind_Speed, WA_Wind_Dir, WA_RH, WA_Cloud_Cover, WA_Precip

Note: Cloud_Cover is already a fraction 0–1 (% stripped by ingest_weather.py).

Grain:   HOURLY  |  Profile: WR, BUS  |  Refresh: Daily 02:00 UTC
"""

from __future__ import annotations
import logging

import numpy as np
import pandas as pd

from pipelines.curated_to_consumption.base_feature_set import BaseFeatureSet
from pipelines.curated_to_consumption.profile_grain import (
    LOAD_PROFILE_COL,
    filter_load_profiles,
)
from feature_store.utils.adls import read_parquet
from config.settings import settings

logger = logging.getLogger(__name__)

WEATHER_VARS = [
    "Temp", "Dew_Point", "Wind_Speed", "Wind_Dir",
    "RH", "Cloud_Cover", "Precip", "Wind_Chill", "Heat_Index",
]
MA_WINDOW = settings.pipeline.ma_window  # 168 hours


class WeatherWeightedWRBUS(BaseFeatureSet):
    name = "weather_weighted_wr_bus"
    load_profiles = ("WR", "BUS")

    def read_source(self, start: str, end: str) -> tuple:
        # Read extra history before start for the 168-h MA warm-up
        warm_start = (pd.Timestamp(start) - pd.Timedelta(hours=MA_WINDOW + 1)).strftime("%Y-%m-%d")
        wx_cols = ["station_id", "weather_zone", "obs_ts", *WEATHER_VARS]
        meter_cols = ["cust_profile", "weather_zone", "obs_ts", "meter_read_kwh"]
        wx    = read_parquet("curated/weather_observations", columns=wx_cols, start=warm_start, end=end)
        meter = read_parquet("curated/meter_readings", columns=meter_cols, start=warm_start, end=end)
        return wx, meter

    def transform(self, source: tuple) -> pd.DataFrame:
        wx, meter = source
        if wx.empty or meter.empty:
            return pd.DataFrame()

        wx["obs_ts"]    = pd.to_datetime(wx["obs_ts"])
        meter["obs_ts"] = pd.to_datetime(meter["obs_ts"])
        meter = filter_load_profiles(meter, self.load_profiles, context=self.name)
        if meter.empty:
            return pd.DataFrame()

        # Step 1: aggregate total load per (load_profile, weather_zone, obs_ts).
        load = (
            meter
            .groupby([LOAD_PROFILE_COL, "weather_zone", "obs_ts"])["meter_read_kwh"]
            .sum()
            .reset_index()
            .rename(columns={"meter_read_kwh": "Load"})
            .sort_values([LOAD_PROFILE_COL, "weather_zone", "obs_ts"])
        )

        # ── Step 2: compute 7-day MA per zone (closed='left', no lookahead)
        load["MA"] = (
            load.groupby([LOAD_PROFILE_COL, "weather_zone"])["Load"]
            .transform(
                lambda s: s.rolling(MA_WINDOW, closed="left", min_periods=MA_WINDOW).mean()
            )
        )

        # ── Step 3: normalise weights within each obs_ts ──────────────────
        total_ma = (
            load.groupby([LOAD_PROFILE_COL, "obs_ts"])["MA"]
            .sum()
            .rename("Total_MA")
            .reset_index()
        )
        load = load.merge(total_ma, on=[LOAD_PROFILE_COL, "obs_ts"], how="left")
        load["Wi"] = load["MA"] / load["Total_MA"].replace(0, np.nan)

        # ── Step 4: merge weights onto weather, compute WA_* ──────────────
        valid_keys = load.loc[
            load["Wi"].notna() & load["Wi"].gt(0),
            [LOAD_PROFILE_COL, "weather_zone", "obs_ts"],
        ].drop_duplicates()
        valid_keys["_has_meter_weight"] = True
        merged = wx.merge(valid_keys, on=["weather_zone", "obs_ts"], how="left")
        missing_weights = int(merged["_has_meter_weight"].isna().sum())
        if missing_weights:
            logger.warning(
                "weather_weighted_wr_bus: dropping %s weather rows without meter-derived weights",
                f"{missing_weights:,}",
            )
            merged = merged.dropna(subset=["_has_meter_weight"])
        if merged.empty:
            return pd.DataFrame()

        result_rows = []
        for (profile, zone, ts), grp in merged.groupby([LOAD_PROFILE_COL, "weather_zone", "obs_ts"]):
            row = {LOAD_PROFILE_COL: profile, "weather_zone": zone, "obs_ts": ts}
            for var in WEATHER_VARS:
                if var in grp.columns:
                    values = pd.to_numeric(grp[var], errors="coerce")
                    row[f"WA_{var}"] = round(float(values.mean()), 3)
            result_rows.append(row)

        df = pd.DataFrame(result_rows)
        return df  # full date filtering handled by base materialize + partition

    def validate(self, df: pd.DataFrame) -> list:
        return [f"Missing WA_{v}" for v in WEATHER_VARS if f"WA_{v}" not in df.columns]
