"""
tests/unit/test_transforms.py
-------------------------------
Unit tests for all feature transformation pipelines.
No Azure connections required — all tests use in-memory DataFrames.

Run with:
    pytest tests/unit/test_transforms.py -v
"""

import numpy as np
import pandas as pd
import pytest


def test_materialization_window_filters_warmup_rows():
    """Materialisation should write only the requested date, not warm-up history."""
    from pipelines.curated_to_consumption.base_feature_set import filter_materialization_window

    df = pd.DataFrame({
        "obs_ts": pd.date_range("2024-01-01", periods=120, freq="h"),
        "value": 1,
    })

    result = filter_materialization_window(df, "2024-01-03", "2024-01-03")

    assert len(result) == 24
    assert result["obs_ts"].min() == pd.Timestamp("2024-01-03 00:00:00")
    assert result["obs_ts"].max() == pd.Timestamp("2024-01-03 23:00:00")


def test_weather_weighted_drops_rows_without_meter_weights():
    """Missing meter weights should not become all-zero weather features."""
    from pipelines.curated_to_consumption.weather_weighted import WeatherWeightedWRBUS

    wx = make_weather_df(hours=200)
    meter = make_meter_df(hours=200)
    meter["weather_zone"] = "OTHER_ZONE"

    result = WeatherWeightedWRBUS().transform((wx, meter))

    assert result.empty


def test_weather_weighted_keeps_rows_with_valid_weights():
    """Valid meter weights should produce non-zero weighted weather values."""
    from pipelines.curated_to_consumption.weather_weighted import WeatherWeightedWRBUS

    wx = make_weather_df(hours=200)
    meter = make_meter_df(hours=200)

    result = WeatherWeightedWRBUS().transform((wx, meter))

    assert not result.empty
    assert (result["WA_Temp"] > 0).all()
    assert result["WA_Temp"].iloc[0] == 21.0


def test_online_sync_dedupes_by_best_feature_row():
    """Duplicate online keys should collapse before SQL MERGE."""
    from pipelines.online_sync.sync_to_sql import _dedupe_for_merge

    df = pd.DataFrame({
        "load_profile": ["WR", "WR", "WR"],
        "weather_zone": ["Z", "Z", "Z"],
        "obs_ts": [pd.Timestamp("2024-01-01")] * 3,
        "WA_Temp": [0.0, 72.5, None],
        "WA_RH": [0.0, 58.0, None],
    })

    result = _dedupe_for_merge(df, ["load_profile", "weather_zone", "obs_ts"], "test")

    assert len(result) == 1
    assert result["WA_Temp"].iloc[0] == 72.5

# ── helpers ──────────────────────────────────────────────────────────────────

def test_incremental_window_reprocesses_late_arrival_days():
    """Incremental runs should cover the full late-arrival lag window."""
    from datetime import date
    from pipelines.curated_to_consumption.run_all import incremental_target_window

    start, end = incremental_target_window(
        lag_days=3,
        max_lag_days=5,
        today=date(2026, 5, 11),
    )

    assert start == "2026-05-06"
    assert end == "2026-05-08"


def test_late_load_recalc_targets_only_load_impacted_features():
    """Late-arriving meter data should not trigger deterministic-only features."""
    from pipelines.curated_to_consumption.run_all import LOAD_IMPACTED_FEATURE_SET_NAMES

    assert "weather_weighted_wr_bus" in LOAD_IMPACTED_FEATURE_SET_NAMES
    assert "weather_weighted_pv" in LOAD_IMPACTED_FEATURE_SET_NAMES
    assert "delayed_mva_pv" in LOAD_IMPACTED_FEATURE_SET_NAMES
    assert "load_lags_pv" in LOAD_IMPACTED_FEATURE_SET_NAMES
    assert "cyclic_features" not in LOAD_IMPACTED_FEATURE_SET_NAMES
    assert "calendar_features" not in LOAD_IMPACTED_FEATURE_SET_NAMES


def test_online_sync_does_not_publish_duplicate_pv_weather_columns():
    """Profile-grain rows let PV publish its own weather columns safely."""
    from pipelines.online_sync.sync_to_sql import FEATURE_SETS, PV_DUPLICATE_WEATHER_COLS

    assert FEATURE_SETS["weather_weighted_pv"] == {}
    assert PV_DUPLICATE_WEATHER_COLS == {}


def test_profile_filter_preserves_raw_customer_profiles():
    """Feature families filter WR/PV/BUS without collapsing raw cust_profile values."""
    from pipelines.curated_to_consumption.profile_grain import filter_load_profiles

    df = pd.DataFrame({
        "cust_profile": ["RESHIWR", "RESLOWR", "RESHIPV", "BUS"],
        "value": [1, 2, 3, 4],
    })

    result = filter_load_profiles(df, ("WR",), context="test")

    assert result["load_profile"].tolist() == ["RESHIWR", "RESLOWR"]


def test_pv_ghi_validation_explains_missing_weather_ghi_source():
    """Missing weather-ingested GHI should surface as all-null GHI warnings."""
    from pipelines.curated_to_consumption.weather_weighted_pv import WeatherWeightedPV

    wx = make_weather_df(hours=200)
    meter = make_meter_df(hours=200, profile="PV")
    result = WeatherWeightedPV().transform((wx, meter))
    errors = WeatherWeightedPV().validate(result)

    assert "WA_Clear_Sky_GHI" in result.columns
    assert result["WA_Clear_Sky_GHI"].isna().all()
    assert any("weather ingestion GHI derivation" in error for error in errors)


def test_cloudy_sky_ghi_uses_fractional_cloud_cover():
    """Cloudy GHI uses Cloud_Cover as 0-1 fraction after weather ingestion."""
    from pipelines.raw_to_curated.solar_ghi import compute_cloudy_sky_ghi

    clear = pd.Series([1000.0, 1000.0, 1000.0])
    cloud = pd.Series([0.0, 0.5, 1.0])

    result = compute_cloudy_sky_ghi(clear, cloud)

    assert result.iloc[0] == 1000.0
    assert abs(result.iloc[1] - 1000.0 * (1 - 0.75 * 0.5) ** 3.4) < 1e-9
    assert abs(result.iloc[2] - 1000.0 * (1 - 0.75) ** 3.4) < 1e-9


def make_hourly_range(start: str, hours: int) -> pd.DatetimeIndex:
    return pd.date_range(start, periods=hours, freq="h")


def make_weather_df(hours: int = 200, n_stations: int = 3) -> pd.DataFrame:
    idx    = make_hourly_range("2024-01-01", hours)
    frames = []
    for i in range(n_stations):
        df = pd.DataFrame({
            "station_id":   f"ST{i}",
            "weather_zone": "ZONE_A",
            "obs_ts":       idx,
            "Temp":         20.0 + i,
            "Dew_Point":    10.0 + i,
            "Wind_Speed":   5.0,
            "Wind_Dir":     180.0,
            "RH":           60.0,
            "Cloud_Cover":  0.5,
            "Precip":       0.0,
            "Wind_Chill":   18.0,
            "Heat_Index":   22.0,
        })
        frames.append(df)
    return pd.concat(frames, ignore_index=True)


def make_meter_df(hours: int = 200, n_meters: int = 5, profile: str = "WR") -> pd.DataFrame:
    idx    = make_hourly_range("2024-01-01", hours)
    frames = []
    for i in range(n_meters):
        df = pd.DataFrame({
            "meter_id":          f"M{i:03d}",
            "cust_profile":      profile,
            "weather_zone":      "ZONE_A",
            "obs_ts":            idx,
            "meter_read_kwh":    100.0 + i * 10,
            "Import_HourlykWh":  80.0 + i * 8,
            "Export_HourlykWh":  20.0 + i * 2,
        })
        frames.append(df)
    return pd.concat(frames, ignore_index=True)


# ═══════════════════════════════════════════════════════════════════════════
# 1. Ingest weather — in-memory cleansing
# ═══════════════════════════════════════════════════════════════════════════

def test_cloud_cover_percent_stripping():
    """Cloud_Cover '75%' → 0.75 as float fraction."""
    df = pd.DataFrame({"Cloud_Cover": ["75%", "100%", "0%", "nan", None, "50"]})
    result = (
        df["Cloud_Cover"]
        .astype(str)
        .str.replace("%", "", regex=False)
        .str.strip()
        .replace("nan", pd.NA)
        .pipe(pd.to_numeric, errors="coerce")
        .div(100)
    )
    assert abs(result.iloc[0] - 0.75) < 1e-9
    assert abs(result.iloc[1] - 1.00) < 1e-9
    assert abs(result.iloc[2] - 0.00) < 1e-9
    assert pd.isna(result.iloc[3])
    assert pd.isna(result.iloc[4])
    assert abs(result.iloc[5] - 0.50) < 1e-9


def test_obs_ts_cast():
    """ObsTime string should cast cleanly to datetime."""
    df = pd.DataFrame({"obs_ts": ["2024-01-01 06:00:00", "2024-01-01 07:00:00"]})
    df["obs_ts"] = pd.to_datetime(df["obs_ts"])
    assert np.issubdtype(df["obs_ts"].dtype, np.datetime64)


def test_weather_ffill():
    """Forward-fill should fill up to limit=2, leaving longer gaps as NaN."""
    s = pd.Series([1.0, None, None, None, 5.0])
    filled = s.ffill(limit=2)
    assert filled.iloc[1] == 1.0
    assert filled.iloc[2] == 1.0
    assert pd.isna(filled.iloc[3])   # gap > 2 → still NaN


# ═══════════════════════════════════════════════════════════════════════════
# 2. Cyclic encoding
# ═══════════════════════════════════════════════════════════════════════════

def test_cyclic_encoding_range():
    """All sin/cos values must be in [-1, 1]."""
    from pipelines.curated_to_consumption.cyclic_encoding import CyclicFeaturesSet
    fs  = CyclicFeaturesSet()
    raw = fs.read_source("2024-01-01", "2024-01-07")
    df  = fs.transform(raw)
    for col in ["HE_sin","HE_cos","Weekday_sin","Weekday_cos",
                "Month_sin","Month_cos","DOY_sin","DOY_cos"]:
        assert df[col].between(-1, 1).all(), f"{col} out of [-1,1] range"


def test_cyclic_encoding_orthogonality():
    """sin² + cos² should equal 1 for each pair."""
    from pipelines.curated_to_consumption.cyclic_encoding import CyclicFeaturesSet
    fs  = CyclicFeaturesSet()
    raw = fs.read_source("2024-06-01", "2024-06-01")
    df  = fs.transform(raw)
    for prefix in ["HE","Weekday","Month","DOY"]:
        total = df[f"{prefix}_sin"]**2 + df[f"{prefix}_cos"]**2
        assert (total - 1.0).abs().max() < 1e-6, f"{prefix} sin²+cos² ≠ 1"


def test_cyclic_encoding_no_nulls():
    """Cyclic features must have zero nulls (deterministic)."""
    from pipelines.curated_to_consumption.cyclic_encoding import CyclicFeaturesSet
    fs  = CyclicFeaturesSet()
    raw = fs.read_source("2024-01-01", "2024-01-31")
    df  = fs.transform(raw)
    assert df.isnull().sum().sum() == 0


def test_cyclic_hourly_count():
    """One row per hour for the full date range."""
    from pipelines.curated_to_consumption.cyclic_encoding import CyclicFeaturesSet
    fs  = CyclicFeaturesSet()
    raw = fs.read_source("2024-01-01", "2024-01-07")
    df  = fs.transform(raw)
    assert len(df) == 7 * 24


# ═══════════════════════════════════════════════════════════════════════════
# 3. Calendar features
# ═══════════════════════════════════════════════════════════════════════════

def test_calendar_seasons_mutually_exclusive():
    """Exactly one season flag should be 1 for every row."""
    from pipelines.curated_to_consumption.calendar_features import CalendarFeaturesSet
    fs  = CalendarFeaturesSet()
    raw = fs.read_source("2024-01-01", "2024-12-31")
    df  = fs.transform(raw)
    season_sum = df[["Is_Winter","Is_Spring","Is_Summer","Is_Fall"]].sum(axis=1)
    assert (season_sum == 1).all(), "Season flags are not mutually exclusive"


def test_calendar_weekend_flag():
    """2024-01-06 is a Saturday → Is_Weekend = 1."""
    from pipelines.curated_to_consumption.calendar_features import CalendarFeaturesSet
    fs  = CalendarFeaturesSet()
    raw = fs.read_source("2024-01-06", "2024-01-06")
    df  = fs.transform(raw)
    assert (df["Is_Weekend"] == 1).all()


def test_calendar_weekday_flag():
    """2024-01-08 is a Monday → Is_Weekend = 0."""
    from pipelines.curated_to_consumption.calendar_features import CalendarFeaturesSet
    fs  = CalendarFeaturesSet()
    raw = fs.read_source("2024-01-08", "2024-01-08")
    df  = fs.transform(raw)
    assert (df["Is_Weekend"] == 0).all()


def test_calendar_no_nulls():
    """Calendar flags must have zero nulls."""
    from pipelines.curated_to_consumption.calendar_features import CalendarFeaturesSet
    fs  = CalendarFeaturesSet()
    raw = fs.read_source("2024-01-01", "2024-03-31")
    df  = fs.transform(raw)
    flag_cols = ["Is_Winter","Is_Spring","Is_Summer","Is_Fall","Is_Weekend",
                 "NERC_Holidays","National_Holidays","State_Holidays","Optional_Holidays"]
    assert df[flag_cols].isnull().sum().sum() == 0


# ═══════════════════════════════════════════════════════════════════════════
# 4. Thermal stress
# ═══════════════════════════════════════════════════════════════════════════

def test_hdd_cdd_non_negative():
    """HDD and CDD must always be >= 0."""
    from pipelines.curated_to_consumption.thermal_stress import ThermalStressSet
    df = pd.DataFrame({
        "obs_ts":       pd.date_range("2024-01-01", periods=5, freq="h"),
        "load_profile": "BUS",
        "weather_zone": "ZONE_A",
        "WA_Temp":      [30, 45, 55, 65, 80],
    })
    fs = ThermalStressSet()
    result = fs.transform(df)
    assert (result["HDD"] >= 0).all()
    assert (result["CDD"] >= 0).all()


def test_hdd_formula():
    """HDD = max(0, 45 - WA_Temp). At WA_Temp=30 → HDD=15."""
    from pipelines.curated_to_consumption.thermal_stress import ThermalStressSet
    df = pd.DataFrame({
        "obs_ts":       pd.date_range("2024-01-01", periods=1, freq="h"),
        "load_profile": "BUS",
        "weather_zone": "ZONE_A",
        "WA_Temp":      [30.0],
    })
    result = ThermalStressSet().transform(df)
    assert abs(result["HDD"].iloc[0] - 15.0) < 1e-6


def test_cdd_formula():
    """CDD = max(0, WA_Temp - 65). At WA_Temp=80 → CDD=15."""
    from pipelines.curated_to_consumption.thermal_stress import ThermalStressSet
    df = pd.DataFrame({
        "obs_ts":       pd.date_range("2024-01-01", periods=1, freq="h"),
        "load_profile": "BUS",
        "weather_zone": "ZONE_A",
        "WA_Temp":      [80.0],
    })
    result = ThermalStressSet().transform(df)
    assert abs(result["CDD"].iloc[0] - 15.0) < 1e-6


def test_hdd_cdd_at_base():
    """At exactly the base temperatures HDD=0 and CDD=0."""
    from pipelines.curated_to_consumption.thermal_stress import ThermalStressSet
    df = pd.DataFrame({
        "obs_ts":       pd.date_range("2024-01-01", periods=2, freq="h"),
        "load_profile": "BUS",
        "weather_zone": "ZONE_A",
        "WA_Temp":      [45.0, 65.0],
    })
    result = ThermalStressSet().transform(df)
    assert result["HDD"].iloc[0] == 0.0
    assert result["CDD"].iloc[1] == 0.0


# ═══════════════════════════════════════════════════════════════════════════
# 5. Non-linear weather features
# ═══════════════════════════════════════════════════════════════════════════

def test_temp_squared():
    """Temp_Squared = WA_Temp²."""
    from pipelines.curated_to_consumption.nonlinear_weather import NonlinearWeatherSet
    idx = pd.date_range("2024-01-01", periods=24, freq="h")
    wx  = pd.DataFrame({"obs_ts": idx, "load_profile": "WR", "weather_zone": "Z", "WA_Temp": 10.0})
    cyc = pd.DataFrame({"obs_ts": idx, "HE_sin": 0.5, "HE_cos": 0.866})
    result = NonlinearWeatherSet().transform((wx, cyc))
    assert (result["Temp_Squared"] - 100.0).abs().max() < 1e-3


def test_temp_interaction():
    """Temp_Interaction_Sin = WA_Temp × HE_sin."""
    from pipelines.curated_to_consumption.nonlinear_weather import NonlinearWeatherSet
    idx = pd.date_range("2024-01-01", periods=24, freq="h")
    wx  = pd.DataFrame({"obs_ts": idx, "load_profile": "WR", "weather_zone": "Z", "WA_Temp": 20.0})
    cyc = pd.DataFrame({"obs_ts": idx, "HE_sin": 0.5, "HE_cos": 0.866})
    result = NonlinearWeatherSet().transform((wx, cyc))
    assert (result["Temp_Interaction_Sin"] - 10.0).abs().max() < 1e-3
    assert (result["Temp_Interaction_Cos"] - 17.32).abs().max() < 1e-2


# ═══════════════════════════════════════════════════════════════════════════
# 6. PV load lags
# ═══════════════════════════════════════════════════════════════════════════

def test_lag_shifts_correctly():
    """lag_1 at hour T should equal Load at hour T-1."""
    from pipelines.curated_to_consumption.lag_features_pv import LoadLagsPV
    idx  = pd.date_range("2024-01-01", periods=50, freq="h")
    data = pd.DataFrame({
        "meter_id":          "M001",
        "cust_profile":      "PV",
        "weather_zone":      "Z",
        "obs_ts":            idx,
        "Export_HourlykWh":  range(50),
    })
    result = LoadLagsPV().transform(data)
    # lag_1 at row 1 should equal row 0's load
    assert result["lag_1"].iloc[1] == 0.0
    assert result["lag_1"].iloc[2] == 1.0


def test_lag_24_correct():
    """lag_24 at hour 24 should equal load at hour 0."""
    from pipelines.curated_to_consumption.lag_features_pv import LoadLagsPV
    idx  = pd.date_range("2024-01-01", periods=50, freq="h")
    data = pd.DataFrame({
        "meter_id":          "M001",
        "cust_profile":      "PV",
        "weather_zone":      "Z",
        "obs_ts":            idx,
        "Export_HourlykWh":  [float(i) for i in range(50)],
    })
    result = LoadLagsPV().transform(data)
    assert result["lag_24"].iloc[24] == 0.0


# ═══════════════════════════════════════════════════════════════════════════
# 7. Delayed MVA PV
# ═══════════════════════════════════════════════════════════════════════════

def test_delayed_mva_length():
    """Output should have same number of rows as input (NaN for warm-up)."""
    from pipelines.curated_to_consumption.delayed_mva_pv import DelayedMVA_PV
    idx = pd.date_range("2024-01-01", periods=100, freq="h")
    src = pd.DataFrame({
        "obs_ts":       idx,
        "load_profile": "PV",
        "weather_zone": "Z",
        "WA_Temp":      np.sin(np.linspace(0, 4*np.pi, 100)) * 10 + 60,
    })
    result = DelayedMVA_PV().transform(src)
    assert len(result) == 100


def test_delayed_mva_warmup_nans():
    """First DELAY + WINDOW - 1 = 5 rows should be NaN (not enough data)."""
    from pipelines.curated_to_consumption.delayed_mva_pv import DelayedMVA_PV
    idx = pd.date_range("2024-01-01", periods=50, freq="h")
    src = pd.DataFrame({
        "obs_ts":       idx,
        "load_profile": "PV",
        "weather_zone": "Z",
        "WA_Temp":      60.0,
    })
    result = DelayedMVA_PV().transform(src)
    # delay=2, window=4 → first 5 rows NaN
    assert result["WA_Temp_ma4_delay2"].iloc[:5].isna().all()


# ═══════════════════════════════════════════════════════════════════════════
# 8. Growth tracking
# ═══════════════════════════════════════════════════════════════════════════

def test_hours_since_epoch_positive():
    """hours_since_epoch must be positive for any date after 2015-01-01."""
    from pipelines.curated_to_consumption.growth_tracking import GrowthTrackingSet
    meter_df = make_meter_df(hours=5)
    result   = GrowthTrackingSet().transform(meter_df)
    assert (result["hours_since_epoch"] > 0).all()


def test_active_premises_count():
    """Active_premises should equal the number of distinct meters per zone."""
    from pipelines.curated_to_consumption.growth_tracking import GrowthTrackingSet
    meter_df = make_meter_df(hours=1, n_meters=7)
    result   = GrowthTrackingSet().transform(meter_df)
    assert result["Active_premises"].iloc[0] == 7


# ═══════════════════════════════════════════════════════════════════════════
# 9. Temp lags validation
# ═══════════════════════════════════════════════════════════════════════════

def test_temp_lags_structure():
    """Output must contain 18 lag columns (6 per variable × 3 variables)."""
    from pipelines.curated_to_consumption.temp_lags import TempLagsWRBUS
    idx = pd.date_range("2024-01-01", periods=30, freq="h")
    src = pd.DataFrame({
        "obs_ts":        idx,
        "load_profile":  "WR",
        "weather_zone":  "Z",
        "WA_Temp":       70.0,
        "WA_Wind_Chill": 65.0,
        "WA_Heat_Index": 75.0,
    })
    result = TempLagsWRBUS().transform(src)
    lag_cols = [c for c in result.columns if "_lag_" in c]
    assert len(lag_cols) == 18


def test_temp_lags_shift():
    """WA_Temp_lag_1h at T should equal WA_Temp at T-1."""
    from pipelines.curated_to_consumption.temp_lags import TempLagsWRBUS
    idx = pd.date_range("2024-01-01", periods=10, freq="h")
    temps = [float(i * 2) for i in range(10)]
    src = pd.DataFrame({
        "obs_ts":        idx,
        "load_profile":  "WR",
        "weather_zone":  "Z",
        "WA_Temp":       temps,
        "WA_Wind_Chill": 60.0,
        "WA_Heat_Index": 70.0,
    })
    result = TempLagsWRBUS().transform(src)
    assert result["WA_Temp_lag_1h"].iloc[2] == temps[1]


# ═══════════════════════════════════════════════════════════════════════════
# 10. Temp MVA
# ═══════════════════════════════════════════════════════════════════════════

def test_temp_mva_wr_columns():
    """Output must contain 12 MVA columns (6 windows × 2 variables)."""
    from pipelines.curated_to_consumption.temp_mva_wr import TempMVA_WR
    idx = pd.date_range("2024-01-01", periods=60, freq="h")
    src = pd.DataFrame({
        "obs_ts":        idx,
        "load_profile":  "WR",
        "weather_zone":  "Z",
        "WA_Temp":       70.0,
        "WA_Wind_Speed": 10.0,
    })
    result = TempMVA_WR().transform(src)
    mva_cols = [c for c in result.columns if "_mva" in c]
    assert len(mva_cols) == 12


def test_temp_mva_bus_columns():
    """Output must contain exactly 3 MVA columns."""
    from pipelines.curated_to_consumption.temp_mva_bus import TempMVA_BUS
    idx = pd.date_range("2024-01-01", periods=10, freq="h")
    src = pd.DataFrame({
        "obs_ts":        idx,
        "load_profile":  "BUS",
        "weather_zone":  "Z",
        "WA_Temp":       70.0,
        "WA_Wind_Chill": 65.0,
        "WA_Heat_Index": 75.0,
    })
    result = TempMVA_BUS().transform(src)
    mva_cols = [c for c in result.columns if "3h_mva" in c]
    assert len(mva_cols) == 3
