"""
Helpers for station-level clear-sky and cloud-adjusted GHI features.

Weather ingestion is at station/region grain. Station latitude/longitude is
derived from WEATHER_STATION_MAPPING ZIP codes, then pvlib supplies clear-sky
GHI for each hourly observation.
"""

from __future__ import annotations

import logging

import numpy as np
import pandas as pd

logger = logging.getLogger(__name__)

DEFAULT_TZ = "America/Chicago"
CLOUD_ATTENUATION_COEFFICIENT = 0.75
CLOUD_ATTENUATION_EXPONENT = 3.4


def _normalize_zip(value: object) -> str | None:
    if pd.isna(value):
        return None
    text = str(value).strip()
    if not text:
        return None
    if "." in text:
        text = text.split(".", 1)[0]
    digits = "".join(ch for ch in text if ch.isdigit())
    if not digits:
        return None
    return digits.zfill(5)[:5]


def build_station_locations(mapping_df: pd.DataFrame, tz: str = DEFAULT_TZ) -> pd.DataFrame:
    """
    Resolve station ZIP mappings to one averaged lat/long per weather zone/station.

    Required columns:
      station_id, weather_zone, station_zip
    """
    required = {"station_id", "weather_zone", "station_zip"}
    missing = required - set(mapping_df.columns)
    if missing:
        logger.warning("station location mapping missing columns: %s", sorted(missing))
        return pd.DataFrame(columns=["weather_zone", "station_id", "latitude", "longitude", "tz"])

    try:
        import pgeocode
    except ImportError:
        logger.warning("pgeocode is not installed; Clear_Sky_GHI and Cloudy_Sky_GHI will be null")
        return pd.DataFrame(columns=["weather_zone", "station_id", "latitude", "longitude", "tz"])

    mapping = mapping_df[["weather_zone", "station_id", "station_zip"]].dropna().copy()
    mapping["station_zip"] = mapping["station_zip"].map(_normalize_zip)
    mapping = mapping.dropna(subset=["station_zip"]).drop_duplicates()
    if mapping.empty:
        return pd.DataFrame(columns=["weather_zone", "station_id", "latitude", "longitude", "tz"])

    try:
        nomi = pgeocode.Nominatim("us")
        zip_locations = nomi.query_postal_code(mapping["station_zip"].drop_duplicates().tolist())
    except Exception as exc:
        logger.warning("Unable to resolve station ZIP locations with pgeocode: %s", exc)
        return pd.DataFrame(columns=["weather_zone", "station_id", "latitude", "longitude", "tz"])
    zip_locations = zip_locations[["postal_code", "latitude", "longitude"]].rename(
        columns={"postal_code": "station_zip"}
    )
    zip_locations["station_zip"] = zip_locations["station_zip"].map(_normalize_zip)

    mapping = mapping.merge(zip_locations, on="station_zip", how="left")
    mapping = mapping.dropna(subset=["latitude", "longitude"])
    if mapping.empty:
        return pd.DataFrame(columns=["weather_zone", "station_id", "latitude", "longitude", "tz"])

    locations = (
        mapping.groupby(["weather_zone", "station_id"], as_index=False)
        .agg(latitude=("latitude", "mean"), longitude=("longitude", "mean"))
    )
    locations["tz"] = tz
    return locations


def compute_cloudy_sky_ghi(clear_sky_ghi: pd.Series, cloud_cover: pd.Series) -> pd.Series:
    """
    Apply the cloud cover attenuation formula.

    Cloud_Cover is expected as a 0-1 fraction after weather ingestion. Values
    over 1 are treated as raw percents and divided by 100 defensively.
    """
    clear = pd.to_numeric(clear_sky_ghi, errors="coerce")
    if cloud_cover is None:
        cloud_cover = pd.Series(np.nan, index=clear.index)
    cloud = pd.to_numeric(cloud_cover, errors="coerce")
    cloud = cloud.where(cloud <= 1, cloud / 100)
    attenuation = np.maximum(0, 1 - CLOUD_ATTENUATION_COEFFICIENT * cloud)
    return clear * np.power(attenuation, CLOUD_ATTENUATION_EXPONENT)


def _localize_obs_ts(obs_ts: pd.Series, tz: str) -> pd.Series:
    dt = pd.to_datetime(obs_ts, errors="coerce")
    if getattr(dt.dt, "tz", None) is None:
        return dt.dt.tz_localize(tz, nonexistent="shift_forward", ambiguous="NaT")
    return dt.dt.tz_convert(tz)


def add_clear_and_cloudy_sky_ghi(
    weather_df: pd.DataFrame,
    station_locations: pd.DataFrame,
    tz: str = DEFAULT_TZ,
) -> pd.DataFrame:
    """
    Add Clear_Sky_GHI and Cloudy_Sky_GHI to station-level weather observations.
    """
    df = weather_df.copy()
    df["Clear_Sky_GHI"] = pd.NA
    df["Cloudy_Sky_GHI"] = pd.NA

    if df.empty:
        return df

    if station_locations.empty:
        logger.warning("No station locations available; GHI columns will remain null")
        return df

    try:
        import pvlib
    except ImportError:
        logger.warning("pvlib is not installed; GHI columns will remain null")
        return df

    loc_cols = ["weather_zone", "station_id", "latitude", "longitude", "tz"]
    locations = station_locations[loc_cols].dropna(subset=["latitude", "longitude"]).drop_duplicates()
    df = df.merge(locations, on=["weather_zone", "station_id"], how="left")
    if df[["latitude", "longitude"]].isna().all(axis=None):
        logger.warning("Weather rows did not match station ZIP locations; GHI columns will remain null")
        return df.drop(columns=["latitude", "longitude", "tz"], errors="ignore")

    df["_localized_obs_ts"] = _localize_obs_ts(df["obs_ts"], tz)

    for _, grp in df.dropna(subset=["latitude", "longitude", "_localized_obs_ts"]).groupby(
        ["weather_zone", "station_id", "latitude", "longitude", "tz"],
        dropna=False,
    ):
        row0 = grp.iloc[0]
        local_tz = row0["tz"] if pd.notna(row0["tz"]) else tz
        location = pvlib.location.Location(
            latitude=float(row0["latitude"]),
            longitude=float(row0["longitude"]),
            tz=local_tz,
        )
        times = pd.DatetimeIndex(grp["_localized_obs_ts"]).dropna().unique().sort_values()
        if len(times) == 0:
            continue
        try:
            clearsky = location.get_clearsky(times)["ghi"]
        except Exception as exc:
            logger.warning(
                "Unable to compute clear-sky GHI for station %s/%s: %s",
                row0["weather_zone"],
                row0["station_id"],
                exc,
            )
            continue
        clear_values = grp["_localized_obs_ts"].map(clearsky)
        df.loc[grp.index, "Clear_Sky_GHI"] = clear_values.to_numpy()

    df["Clear_Sky_GHI"] = pd.to_numeric(df["Clear_Sky_GHI"], errors="coerce")
    df["Cloudy_Sky_GHI"] = compute_cloudy_sky_ghi(df["Clear_Sky_GHI"], df.get("Cloud_Cover"))
    return df.drop(columns=["latitude", "longitude", "tz", "_localized_obs_ts"], errors="ignore")
