"""
pipelines/curated_to_consumption/calendar_features.py
------------------------------------------------------
Calendar and holiday feature set (from CE_ST_LF__Feature_definitions.xlsx).

Features:
  Is_Winter, Is_Summer, Is_Fall, Is_Spring  (meteorological seasons)
  Is_Weekend
  NERC_Holidays, National_Holidays, State_Holidays, Optional_Holidays

Holiday categories (as per feature definition sheet):
  NERC_Holidays:     New Year's Day, Memorial Day, Independence Day,
                     Labor Day, Thanksgiving, Christmas Day
  National_Holidays: above + MLK Day, Presidents' Day, Veterans Day
  State_Holidays:    Texas Independence Day, San Jacinto Day,
                     Emancipation Day in Texas, LBJ Day,
                     Friday After Thanksgiving, Christmas Eve,
                     Day After Christmas
  Optional_Holidays: Good Friday, Rosh Hashanah, Yom Kippur
                     (IL holidays added for Rosh Hashanah / Yom Kippur)

Grain:   HOURLY  |  Profile: WR, BUS, PV  |  Refresh: Daily 02:00 UTC
"""

from __future__ import annotations
import logging

import pandas as pd

from pipelines.curated_to_consumption.base_feature_set import BaseFeatureSet

logger = logging.getLogger(__name__)

NERC_HOLIDAYS = [
    "New Year's Day", "Memorial Day", "Independence Day",
    "Labor Day", "Thanksgiving", "Christmas Day",
]
NATIONAL_HOLIDAYS = [
    "New Year's Day", "Martin Luther King Jr. Day", "Presidents' Day",
    "Memorial Day", "Independence Day", "Veterans Day",
    "Thanksgiving", "Christmas Day",
]
STATE_HOLIDAYS = [
    "Texas Independence Day", "San Jacinto Day",
    "Emancipation Day In Texas", "Lyndon Baines Johnson Day",
    "Friday After Thanksgiving", "Christmas Eve", "Day After Christmas",
]
OPTIONAL_HOLIDAYS = ["Good Friday", "Rosh Hashanah", "Yom Kippur"]


def _build_holiday_df(years: list) -> pd.DataFrame:
    """Return a DataFrame of holiday dates with category flags."""
    try:
        import holidays as hol_lib
    except ImportError:
        logger.warning("'holidays' package not installed — all holiday flags will be 0. "
                       "Install with: pip install holidays")
        return pd.DataFrame(columns=["Date", "NERC_Holidays", "National_Holidays",
                                     "State_Holidays", "Optional_Holidays"])

    dates, descr = [], []
    for year in years:
        for d, n in sorted(hol_lib.US(subdiv="TX", years=year).items()):
            dates.append(d)
            descr.append(n)
        # Add IL religious holidays (Rosh Hashanah, Yom Kippur)
        for d, n in sorted(hol_lib.country_holidays("US", subdiv="IL", years=year).items()):
            if n in ("Rosh Hashanah", "Yom Kippur"):
                dates.append(d)
                descr.append(n)

    df = pd.DataFrame({"Date": dates, "Description": descr})
    df["NERC_Holidays"]     = df["Description"].isin(NERC_HOLIDAYS).astype(int)
    df["National_Holidays"] = df["Description"].isin(NATIONAL_HOLIDAYS).astype(int)
    df["State_Holidays"]    = df["Description"].isin(STATE_HOLIDAYS).astype(int)
    df["Optional_Holidays"] = df["Description"].isin(OPTIONAL_HOLIDAYS).astype(int)

    # Remove "(observed)" entries that don't belong to any category
    is_observed  = df["Description"].str.contains(r"\(observed\)", regex=True)
    in_category  = df[["NERC_Holidays", "National_Holidays",
                        "State_Holidays", "Optional_Holidays"]].any(axis=1)
    df = df[~(is_observed & ~in_category)].drop_duplicates("Date").sort_values("Date")

    return df[["Date", "NERC_Holidays", "National_Holidays",
               "State_Holidays", "Optional_Holidays"]]


class CalendarFeaturesSet(BaseFeatureSet):
    name = "calendar_features"

    def read_source(self, start: str, end: str) -> pd.DataFrame:
        """Generate hourly timestamp spine — no source data needed."""
        idx = pd.date_range(
            start=start,
            end=pd.Timestamp(end) + pd.Timedelta("23h"),
            freq="h",
        )
        return pd.DataFrame({"obs_ts": idx})

    def transform(self, df: pd.DataFrame) -> pd.DataFrame:
        df = df.copy()
        df["obs_ts"] = pd.to_datetime(df["obs_ts"])
        ts = df["obs_ts"]

        # Season flags (meteorological)
        df["Is_Winter"] = ((ts.dt.month == 12) | (ts.dt.month <= 2)).astype(int)
        df["Is_Spring"] = ts.dt.month.between(3,  5).astype(int)
        df["Is_Summer"] = ts.dt.month.between(6,  8).astype(int)
        df["Is_Fall"]   = ts.dt.month.between(9, 11).astype(int)

        # Weekend flag
        df["Is_Weekend"] = (ts.dt.dayofweek >= 5).astype(int)

        # Holiday flags
        years   = ts.dt.year.unique().tolist()
        hol_df  = _build_holiday_df(years)

        df["_date"] = ts.dt.date
        if not hol_df.empty:
            hol_df["Date"] = pd.to_datetime(hol_df["Date"]).dt.date
            df = df.merge(hol_df.rename(columns={"Date": "_date"}),
                          on="_date", how="left")
        else:
            for col in ["NERC_Holidays", "National_Holidays",
                        "State_Holidays", "Optional_Holidays"]:
                df[col] = 0

        for col in ["NERC_Holidays", "National_Holidays",
                    "State_Holidays", "Optional_Holidays"]:
            df[col] = df[col].fillna(0).astype(int)

        return df.drop(columns=["_date"])

    def validate(self, df: pd.DataFrame) -> list:
        required = [
            "Is_Winter", "Is_Summer", "Is_Fall", "Is_Spring", "Is_Weekend",
            "NERC_Holidays", "National_Holidays", "State_Holidays", "Optional_Holidays",
        ]
        return [f"Missing {c}" for c in required if c not in df.columns]
