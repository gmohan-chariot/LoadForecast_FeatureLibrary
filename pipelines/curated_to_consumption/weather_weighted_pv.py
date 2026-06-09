"""
pipelines/curated_to_consumption/weather_weighted_pv.py
---------------------------------------------------------
Computes PV-profile weighted average weather features.

PV weighting algorithm (from CE_ST_LF__Feature_definitions.xlsx):
  R{import,L} = Import_L / total_Import_load
  R{export,L} = Export_L / total_Export_load
  SL          = |R{import,L} - R{export,L}|   (absolute net importance score)
  WL          = SL / sum(SL)                   (normalised PV weight)

Features produced:
  WA_Temp, WA_Dew_Point, WA_Wind_Chill, WA_Heat_Index, WA_Wind_Speed,
  WA_Wind_Dir, WA_RH, WA_Cloud_Cover, WA_Precip,
  WA_Clear_Sky_GHI, WA_Cloudy_Sky_GHI

Grain:   HOURLY  |  Profile: PV  |  Refresh: Daily 02:00 UTC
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

logger = logging.getLogger(__name__)

WEATHER_VARS = [
    "Temp", "Dew_Point", "Wind_Speed", "Wind_Dir",
    "RH", "Cloud_Cover", "Precip", "Wind_Chill", "Heat_Index",
    "Clear_Sky_GHI", "Cloudy_Sky_GHI",
]
GHI_VARS = ["Clear_Sky_GHI", "Cloudy_Sky_GHI"]


class WeatherWeightedPV(BaseFeatureSet):
    name = "weather_weighted_pv"
    load_profiles = ("PV",)

    def read_source(self, start: str, end: str) -> tuple:
        wx    = read_parquet("curated/weather_observations", start=start, end=end)
        meter = read_parquet("curated/meter_readings",       start=start, end=end)
        return wx, meter

    def transform(self, source: tuple) -> pd.DataFrame:
        wx, meter = source[:2]
        if wx.empty or meter.empty:
            return pd.DataFrame()

        wx["obs_ts"]    = pd.to_datetime(wx["obs_ts"])
        meter["obs_ts"] = pd.to_datetime(meter["obs_ts"])
        meter = filter_load_profiles(meter, self.load_profiles, context=self.name)
        if meter.empty:
            return pd.DataFrame()

        for col in GHI_VARS:
            if col not in wx.columns:
                wx[col] = pd.NA
                logger.warning(
                    "weather_weighted_pv: %s missing from curated/weather_observations; "
                    "run weather ingestion with pvlib and pgeocode installed",
                    col,
                )

        # ── Compute PV weights ─────────────────────────────────────────────
        if "Import_HourlykWh" in meter.columns and "Export_HourlykWh" in meter.columns:
            station_agg = (
                meter
                .groupby([LOAD_PROFILE_COL, "weather_zone", "obs_ts"])
                .agg(
                    station_import=("Import_HourlykWh", "sum"),
                    station_export=("Export_HourlykWh", "sum"),
                )
                .reset_index()
            )
            totals = (
                station_agg
                .groupby([LOAD_PROFILE_COL, "obs_ts"])
                .agg(total_import=("station_import", "sum"),
                     total_export=("station_export", "sum"))
                .reset_index()
            )
            station_agg = station_agg.merge(totals, on=[LOAD_PROFILE_COL, "obs_ts"], how="left")
            station_agg["R_import"] = (
                station_agg["station_import"] /
                station_agg["total_import"].replace(0, np.nan)
            )
            station_agg["R_export"] = (
                station_agg["station_export"] /
                station_agg["total_export"].replace(0, np.nan)
            )
            station_agg["SL"] = (
                station_agg["R_import"] - station_agg["R_export"]
            ).abs()
            sum_sl = (
                station_agg.groupby([LOAD_PROFILE_COL, "obs_ts"])["SL"]
                .sum()
                .rename("sum_SL")
                .reset_index()
            )
            station_agg = station_agg.merge(sum_sl, on=[LOAD_PROFILE_COL, "obs_ts"], how="left")
            station_agg["WL"] = (
                station_agg["SL"] / station_agg["sum_SL"].replace(0, np.nan)
            )
            weights = station_agg[[LOAD_PROFILE_COL, "weather_zone", "obs_ts", "WL"]]
        else:
            # Fallback: equal weights when import/export data is unavailable
            logger.warning(
                "Import_HourlykWh / Export_HourlykWh not found — using equal PV weights"
            )
            zones_ts = wx[["weather_zone", "obs_ts"]].drop_duplicates()
            profiles = meter[[LOAD_PROFILE_COL]].drop_duplicates()
            profiles["_profile_join_key"] = 1
            zones_ts["_profile_join_key"] = 1
            zones_ts = profiles.merge(zones_ts, on="_profile_join_key").drop(columns="_profile_join_key")
            count_per_ts = zones_ts.groupby([LOAD_PROFILE_COL, "obs_ts"]).size().rename("n").reset_index()
            zones_ts = zones_ts.merge(count_per_ts, on=[LOAD_PROFILE_COL, "obs_ts"], how="left")
            zones_ts["WL"] = 1.0 / zones_ts["n"]
            weights = zones_ts[[LOAD_PROFILE_COL, "weather_zone", "obs_ts", "WL"]]

        # ── Merge weights and compute WA_* ─────────────────────────────────
        valid_keys = weights[[LOAD_PROFILE_COL, "weather_zone", "obs_ts"]].drop_duplicates()
        valid_keys["_has_meter_weight"] = True
        merged = wx.merge(valid_keys, on=["weather_zone", "obs_ts"], how="left")
        missing_weights = int(merged["_has_meter_weight"].isna().sum())
        if missing_weights:
            logger.warning(
                "weather_weighted_pv: dropping %s weather rows without meter-derived weights",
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

        return pd.DataFrame(result_rows)

    def validate(self, df: pd.DataFrame) -> list:
        core = ["WA_Temp", "WA_Clear_Sky_GHI", "WA_Cloudy_Sky_GHI"]
        errors = [f"Missing {c}" for c in core if c not in df.columns]
        errors.extend(
            f"{c} is all null; verify station ZIP mapping and weather ingestion GHI derivation"
            for c in ["WA_Clear_Sky_GHI", "WA_Cloudy_Sky_GHI"]
            if c in df.columns and df[c].isna().all()
        )
        return errors
