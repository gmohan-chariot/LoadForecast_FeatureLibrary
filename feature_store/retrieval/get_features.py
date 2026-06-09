"""
feature_store/retrieval/get_features.py
-----------------------------------------
Optional convenience API for data scientists.

USE OF THIS MODULE IS NOT REQUIRED.
Data scientists may access features directly:

  # ADLS (offline / historical):
  import adlfs, pandas as pd
  fs = adlfs.AzureBlobFileSystem(account_name="...", account_key="...")
  df = pd.read_parquet(
      "abfs://chariotfeaturestoresa/consumption/weather_weighted_wr_bus/",
      filesystem=fs,
      filters=[("obs_ts", ">=", "2024-01-01")],
  )

  # Azure SQL (online / 48-hour window — also used by Vue inference):
  import pyodbc, pandas as pd
  conn = pyodbc.connect("DRIVER={ODBC Driver 18 for SQL Server};SERVER=...;")
  df = pd.read_sql(
      "SELECT * FROM ml.features_online WHERE obs_ts >= DATEADD(hour,-48,GETUTCDATE())",
      conn,
  )

Functions:
    get_features()         — offline ADLS read with optional multi-set join
    get_training_dataset() — point-in-time safe join (merge_asof, direction=backward)
    get_online_features()  — Azure SQL ml.features_online read
    list_available_features() — browse ml.feature_registry
"""

from __future__ import annotations
import logging
from typing import List, Optional

import pandas as pd

from feature_store.registry.registry import get_feature, get_all_features
from feature_store.utils.adls import read_parquet
from feature_store.utils.sql import read_sql
from config.settings import settings

logger = logging.getLogger(__name__)


# ── Offline retrieval (ADLS) ──────────────────────────────────────────────

def get_features(
    feature_names: List[str],
    start: str,
    end: str,
    version: int = 1,
) -> pd.DataFrame:
    """
    Retrieve features from the offline ADLS Gen2 consumption store.
    Features from the same feature set are read in a single Parquet scan.
    Features from different sets are joined on shared index columns.

    Args:
        feature_names: List of feature names (from ml.feature_registry).
        start:         Start date YYYY-MM-DD (inclusive).
        end:           End date YYYY-MM-DD (inclusive).
        version:       Feature set version (default 1).

    Returns:
        DataFrame with obs_ts (+ weather_zone where applicable) and all
        requested feature columns.
    """
    if not feature_names:
        raise ValueError("feature_names must not be empty")

    # Look up each feature in the registry
    meta_by_name = {}
    for name in feature_names:
        meta = get_feature(name, version=version)
        if meta is None:
            raise ValueError(
                f"Feature '{name}' v{version} not found in ml.feature_registry. "
                "Check the catalog or register it first."
            )
        meta_by_name[name] = meta

    # Group features by feature_set (same Parquet path)
    groups: dict[str, list] = {}
    for name, meta in meta_by_name.items():
        groups.setdefault(meta["feature_set"], []).append(meta)

    # Read each feature set once
    frames = []
    for fs_name, metas in groups.items():
        adls_path    = metas[0]["adls_path"]
        index_cols   = [c.strip() for c in metas[0]["index_columns"].split(",")]
        feature_cols = [m["feature_name"] for m in metas]

        logger.info(f"Reading '{fs_name}' from {adls_path}")
        df = read_parquet(adls_path, columns=index_cols + feature_cols,
                          start=start, end=end)
        if df.empty:
            logger.warning(f"No data for '{fs_name}' in {start}–{end}")
            continue
        df["obs_ts"] = pd.to_datetime(df["obs_ts"])
        frames.append((df, index_cols))

    if not frames:
        return pd.DataFrame()

    # Join multiple feature sets on shared index columns
    result = frames[0][0]
    for df, index_cols in frames[1:]:
        shared = [c for c in index_cols if c in result.columns]
        result = result.merge(df, on=shared, how="outer")

    logger.info(f"get_features: {len(result):,} rows, {len(result.columns)} columns")
    return result


# ── Training dataset (point-in-time safe) ────────────────────────────────

def get_training_dataset(
    observations: pd.DataFrame,
    feature_names: List[str],
    timestamp_col: str = "obs_ts",
    entity_col: str | List[str] = "weather_zone",
    version: int = 1,
) -> pd.DataFrame:
    """
    Build a training dataset by joining features to an observations DataFrame
    in a point-in-time safe manner (no lookahead / data leakage).

    For each observation row, retrieves the most recent feature values at or
    before the observation timestamp using pandas merge_asof(direction='backward').

    Args:
        observations:   DataFrame with at least entity_col and timestamp_col columns.
        feature_names:  Features to join.
        timestamp_col:  Column in observations holding the event timestamp.
        entity_col:     Column(s) in observations holding entity keys.
                        Use ["load_profile", "weather_zone"] for profile-grain joins.
        version:        Feature version to use.

    Returns:
        observations DataFrame enriched with feature columns.
    """
    if observations.empty:
        return observations

    obs = observations.copy()
    obs[timestamp_col] = pd.to_datetime(obs[timestamp_col])

    start = obs[timestamp_col].min().strftime("%Y-%m-%d")
    end   = obs[timestamp_col].max().strftime("%Y-%m-%d")

    features_df = get_features(feature_names, start, end, version=version)
    if features_df.empty:
        logger.warning("No features retrieved for training dataset window")
        return obs

    features_df["obs_ts"] = pd.to_datetime(features_df["obs_ts"])
    entity_cols = [entity_col] if isinstance(entity_col, str) else list(entity_col)
    features_df = features_df.sort_values(entity_cols + ["obs_ts"])
    obs         = obs.sort_values(entity_cols + [timestamp_col])

    result = pd.merge_asof(
        obs,
        features_df,
        left_on=timestamp_col,
        right_on="obs_ts",
        by=entity_cols,
        direction="backward",  # use most recent feature at or BEFORE event_ts
    )

    logger.info(
        f"get_training_dataset: {len(result):,} rows enriched "
        f"with {len(feature_names)} features"
    )
    return result


# ── Online retrieval (Azure SQL ml.features_online) ───────────────────────

def get_online_features(
    weather_zones: Optional[List[str]] = None,
    load_profiles: Optional[List[str]] = None,
    feature_names: Optional[List[str]] = None,
    hours_back: int = 540,
) -> pd.DataFrame:
    """
    Retrieve recent features from ml.features_online in Azure SQL.

    NOTE: Vue inference pipelines should read ml.features_online directly
    via pyodbc/SQLAlchemy without calling this function.

    Args:
        weather_zones: Optional list of weather zones to filter.
                       None = return all zones.
        load_profiles: Optional list of load profiles to filter.
                       None = return all profiles.
        feature_names: Optional list of specific columns to return.
                       None = return all feature columns.
        hours_back:    How many hours back from now to retrieve (default 48).

    Returns:
        DataFrame with one row per (load_profile, weather_zone, obs_ts).
    """
    col_clause = "*"
    if feature_names:
        safe = ["load_profile", "weather_zone", "obs_ts"] + feature_names
        col_clause = ", ".join(f"[{c}]" for c in safe)

    where_parts = [f"obs_ts >= DATEADD(hour, -{hours_back}, GETUTCDATE())"]
    params: list = []

    if weather_zones:
        placeholders = ", ".join(["?" for _ in weather_zones])
        where_parts.append(f"weather_zone IN ({placeholders})")
        params.extend(weather_zones)
    if load_profiles:
        placeholders = ", ".join(["?" for _ in load_profiles])
        where_parts.append(f"load_profile IN ({placeholders})")
        params.extend(load_profiles)

    where_clause = " AND ".join(where_parts)
    query = (
        f"SELECT {col_clause} "
        f"FROM {settings.schema.features_online} "
        f"WHERE {where_clause} "
        f"ORDER BY load_profile, weather_zone, obs_ts"
    )

    df = read_sql(query, params=params if params else None)
    logger.info(f"get_online_features: {len(df):,} rows")
    return df


# ── Discovery ─────────────────────────────────────────────────────────────

def list_available_features(
    load_profile: Optional[str] = None,
    category: Optional[str] = None,
) -> pd.DataFrame:
    """
    List all available features from ml.feature_registry.

    Args:
        load_profile: Optional filter — 'WR', 'BUS', 'PV', or partial match.
        category:     Optional filter — e.g. 'Weather Weighting', 'Cyclic Features'.

    Returns:
        DataFrame summary of available features.
    """
    df = get_all_features(active_only=True)

    if load_profile:
        df = df[df["load_profile"].str.contains(load_profile, case=False, na=False)]
    if category:
        df = df[df["category"].str.contains(category, case=False, na=False)]

    cols = [
        "feature_name", "feature_set", "category", "load_profile",
        "grain", "dtype", "unit", "description",
        "adls_path", "refresh_schedule", "last_materialised",
        "materialisation_status",
    ]
    return df[[c for c in cols if c in df.columns]]
