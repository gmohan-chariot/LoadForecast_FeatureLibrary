from __future__ import annotations

import pandas as pd

LOAD_PROFILE_COL = "load_profile"
SOURCE_PROFILE_COL = "cust_profile"


def normalize_load_profile(
    df: pd.DataFrame,
    *,
    context: str,
    source_col: str = SOURCE_PROFILE_COL,
) -> pd.DataFrame:
    """Return a copy with a normalized load_profile column."""
    df = df.copy()
    if LOAD_PROFILE_COL not in df.columns and source_col in df.columns:
        df[LOAD_PROFILE_COL] = df[source_col]

    if LOAD_PROFILE_COL not in df.columns:
        raise ValueError(
            f"{context}: expected '{LOAD_PROFILE_COL}' or '{source_col}' "
            "to calculate features at load_profile + weather_zone + obs_ts grain."
        )

    profile = df[LOAD_PROFILE_COL].astype("string").str.strip().str.upper()
    df[LOAD_PROFILE_COL] = profile
    return df[df[LOAD_PROFILE_COL].notna() & df[LOAD_PROFILE_COL].ne("")].copy()


def filter_load_profiles(
    df: pd.DataFrame,
    allowed_profiles: list[str] | tuple[str, ...] | set[str],
    *,
    context: str,
) -> pd.DataFrame:
    """Normalize load_profile and keep only the profiles owned by a feature set."""
    df = normalize_load_profile(df, context=context)
    allowed = {str(profile).strip().upper() for profile in allowed_profiles}
    profile = df[LOAD_PROFILE_COL].astype("string")
    mask = profile.isin(allowed)
    for profile_family in allowed:
        mask = mask | profile.str.endswith(profile_family, na=False)
    return df[mask].copy()


def profile_zone_sort_cols(df: pd.DataFrame) -> list[str]:
    cols = [LOAD_PROFILE_COL, "weather_zone", "obs_ts"]
    return [col for col in cols if col in df.columns]
