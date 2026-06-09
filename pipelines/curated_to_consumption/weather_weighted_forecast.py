"""
Forecast weather-weighted features for WR/BUS and PV profiles.
"""

from __future__ import annotations

import logging

import numpy as np
import pandas as pd

from config.settings import settings
from feature_store.utils.adls import read_parquet
from pipelines.curated_to_consumption.base_feature_set import BaseFeatureSet
from pipelines.curated_to_consumption.profile_grain import (
    LOAD_PROFILE_COL,
    filter_load_profiles,
)

logger = logging.getLogger(__name__)

WEATHER_VARS = [
    "Temp", "Dew_Point", "Wind_Speed", "Wind_Dir",
    "RH", "Cloud_Cover", "Precip", "Wind_Chill", "Heat_Index",
]
PV_WEATHER_VARS = WEATHER_VARS + ["Clear_Sky_GHI", "Cloudy_Sky_GHI"]
GHI_VARS = ["Clear_Sky_GHI", "Cloudy_Sky_GHI"]
MA_WINDOW = settings.pipeline.ma_window


def _latest_zone_weights(weights: pd.DataFrame, value_col: str) -> pd.DataFrame:
    """
    Keep the most recent non-null weight per weather zone and reuse it across
    the forecast horizon, since future meter actuals are not available yet.
    """
    latest = (
        weights.dropna(subset=[value_col])
        .sort_values([LOAD_PROFILE_COL, "weather_zone", "obs_ts"])
        .groupby([LOAD_PROFILE_COL, "weather_zone"], as_index=False)
        .tail(1)
        [[LOAD_PROFILE_COL, "weather_zone", value_col]]
    )
    return latest


class WeatherWeightedWRBUSForecast(BaseFeatureSet):
    name = "weather_weighted_wr_bus_forecast"
    load_profiles = ("WR", "BUS")

    def read_source(self, start: str, end: str) -> tuple:
        warm_start = (pd.Timestamp(start) - pd.Timedelta(hours=MA_WINDOW + 1)).strftime("%Y-%m-%d")
        wx = read_parquet("curated/weather_forecast_observations", start=warm_start, end=end)
        meter = read_parquet("curated/meter_readings", start=warm_start, end=end)
        return wx, meter

    def transform(self, source: tuple) -> pd.DataFrame:
        wx, meter = source
        if wx.empty or meter.empty:
            return pd.DataFrame()

        wx["obs_ts"] = pd.to_datetime(wx["obs_ts"])
        meter["obs_ts"] = pd.to_datetime(meter["obs_ts"])
        meter = filter_load_profiles(meter, self.load_profiles, context=self.name)
        if meter.empty:
            return pd.DataFrame()

        load = (
            meter.groupby([LOAD_PROFILE_COL, "weather_zone", "obs_ts"])["meter_read_kwh"]
            .sum()
            .reset_index()
            .rename(columns={"meter_read_kwh": "Load"})
            .sort_values([LOAD_PROFILE_COL, "weather_zone", "obs_ts"])
        )
        load["MA"] = (
            load.groupby([LOAD_PROFILE_COL, "weather_zone"])["Load"]
            .transform(lambda s: s.rolling(MA_WINDOW, closed="left", min_periods=MA_WINDOW).mean())
        )
        total_ma = load.groupby([LOAD_PROFILE_COL, "obs_ts"])["MA"].sum().rename("Total_MA").reset_index()
        load = load.merge(total_ma, on=[LOAD_PROFILE_COL, "obs_ts"], how="left")
        load["Wi"] = load["MA"] / load["Total_MA"].replace(0, np.nan)
        latest_weights = _latest_zone_weights(load[[LOAD_PROFILE_COL, "weather_zone", "obs_ts", "Wi"]], "Wi")
        merged = wx.merge(latest_weights, on="weather_zone", how="left")
        merged = merged.dropna(subset=["Wi"])
        if merged.empty:
            return pd.DataFrame()

        result_rows = []
        for (profile, zone, ts), grp in merged.groupby([LOAD_PROFILE_COL, "weather_zone", "obs_ts"]):
            row = {LOAD_PROFILE_COL: profile, "weather_zone": zone, "obs_ts": ts}
            for var in WEATHER_VARS:
                if var in grp.columns:
                    values = pd.to_numeric(grp[var], errors="coerce")
                    row[f"WA_{var}_fcst"] = round(float(values.mean()), 3)
            result_rows.append(row)
        return pd.DataFrame(result_rows)

    def validate(self, df: pd.DataFrame) -> list:
        return [f"Missing WA_{v}_fcst" for v in WEATHER_VARS if f"WA_{v}_fcst" not in df.columns]


class WeatherWeightedPVForecast(BaseFeatureSet):
    name = "weather_weighted_pv_forecast"
    load_profiles = ("PV",)

    def read_source(self, start: str, end: str) -> tuple:
        warm_start = (pd.Timestamp(start) - pd.Timedelta(hours=MA_WINDOW + 1)).strftime("%Y-%m-%d")
        wx = read_parquet("curated/weather_forecast_observations", start=start, end=end)
        meter = read_parquet("curated/meter_readings", start=warm_start, end=end)
        return wx, meter

    def transform(self, source: tuple) -> pd.DataFrame:
        wx, meter = source[:2]
        if wx.empty or meter.empty:
            return pd.DataFrame()

        wx["obs_ts"] = pd.to_datetime(wx["obs_ts"])
        meter["obs_ts"] = pd.to_datetime(meter["obs_ts"])
        meter = filter_load_profiles(meter, self.load_profiles, context=self.name)
        if meter.empty:
            return pd.DataFrame()

        for col in GHI_VARS:
            if col not in wx.columns:
                wx[col] = pd.NA
                logger.warning(
                    "weather_weighted_pv_forecast: %s missing from curated/weather_forecast_observations; "
                    "run forecast weather ingestion with pvlib and pgeocode installed",
                    col,
                )

        if "Import_HourlykWh" in meter.columns and "Export_HourlykWh" in meter.columns:
            station_agg = (
                meter.groupby([LOAD_PROFILE_COL, "weather_zone", "obs_ts"])
                .agg(
                    station_import=("Import_HourlykWh", "sum"),
                    station_export=("Export_HourlykWh", "sum"),
                )
                .reset_index()
            )
            totals = (
                station_agg.groupby([LOAD_PROFILE_COL, "obs_ts"])
                .agg(total_import=("station_import", "sum"), total_export=("station_export", "sum"))
                .reset_index()
            )
            station_agg = station_agg.merge(totals, on=[LOAD_PROFILE_COL, "obs_ts"], how="left")
            station_agg["R_import"] = station_agg["station_import"] / station_agg["total_import"].replace(0, np.nan)
            station_agg["R_export"] = station_agg["station_export"] / station_agg["total_export"].replace(0, np.nan)
            station_agg["SL"] = (station_agg["R_import"] - station_agg["R_export"]).abs()
            sum_sl = station_agg.groupby([LOAD_PROFILE_COL, "obs_ts"])["SL"].sum().rename("sum_SL").reset_index()
            station_agg = station_agg.merge(sum_sl, on=[LOAD_PROFILE_COL, "obs_ts"], how="left")
            station_agg["WL"] = station_agg["SL"] / station_agg["sum_SL"].replace(0, np.nan)
            weights = _latest_zone_weights(station_agg[[LOAD_PROFILE_COL, "weather_zone", "obs_ts", "WL"]], "WL")
        else:
            zones_ts = wx[["weather_zone", "obs_ts"]].drop_duplicates()
            zone_count = max(len(zones_ts["weather_zone"].drop_duplicates()), 1)
            zones = zones_ts[["weather_zone"]].drop_duplicates()
            profiles = meter[[LOAD_PROFILE_COL]].drop_duplicates()
            profiles["_profile_join_key"] = 1
            zones["_profile_join_key"] = 1
            weights = profiles.merge(zones, on="_profile_join_key").drop(columns="_profile_join_key")
            weights["WL"] = 1.0 / zone_count

        merged = wx.merge(weights, on="weather_zone", how="left")
        merged = merged.dropna(subset=["WL"])
        if merged.empty:
            return pd.DataFrame()

        result_rows = []
        for (profile, zone, ts), grp in merged.groupby([LOAD_PROFILE_COL, "weather_zone", "obs_ts"]):
            row = {LOAD_PROFILE_COL: profile, "weather_zone": zone, "obs_ts": ts}
            for var in PV_WEATHER_VARS:
                if var in grp.columns:
                    values = pd.to_numeric(grp[var], errors="coerce")
                    row[f"WA_{var}_fcst"] = round(float(values.mean()), 3)
            result_rows.append(row)
        return pd.DataFrame(result_rows)

    def validate(self, df: pd.DataFrame) -> list:
        expected = ["WA_Temp_fcst", "WA_Clear_Sky_GHI_fcst", "WA_Cloudy_Sky_GHI_fcst"]
        errors = [f"Missing {c}" for c in expected if c not in df.columns]
        errors.extend(
            f"{c} is all null; verify station ZIP mapping and forecast weather ingestion GHI derivation"
            for c in ["WA_Clear_Sky_GHI_fcst", "WA_Cloudy_Sky_GHI_fcst"]
            if c in df.columns and df[c].isna().all()
        )
        return errors
