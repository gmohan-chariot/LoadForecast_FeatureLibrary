"""
pipelines/online_sync/sync_to_sql.py
--------------------------------------
Reads the latest features from all ADLS Gen2 /consumption/ Parquet partitions
and bulk-MERGEs them into Azure SQL ml.features_online.

The online store holds a rolling 3-week window.
Old rows are purged each run after the upsert.

Called by run_all.py as Step 8 after all feature pipelines complete.

Vue inference pipelines consume ml.features_online DIRECTLY via pyodbc/SQLAlchemy.
They are NOT triggered from here and require NO changes to this code.

Direct access pattern for Vue inference (no feature_store package needed):
    import pyodbc, pandas as pd
    conn = pyodbc.connect(conn_str)
    df = pd.read_sql(
        "SELECT * FROM ml.features_online "
        "WHERE obs_ts >= DATEADD(hour, -504, GETUTCDATE())",
        conn
    )
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone

import pandas as pd

from config.settings import settings
from feature_store.utils.adls import read_parquet
from feature_store.utils.sql import bulk_merge, execute_sql

logger = logging.getLogger(__name__)

# Map of ADLS feature set path -> online-store column renames.
FEATURE_SETS = {
    "weather_weighted_wr_bus": {},
    "weather_weighted_pv": {},
    "weather_weighted_wr_bus_forecast": {},
    "weather_weighted_pv_forecast": {},
    "cyclic_features": {},
    "calendar_features": {},
    "load_lags_pv": {},
    "temp_lags_wr_bus": {},
    "temp_lags_wr_bus_forecast": {},
    "temp_mva_wr": {},
    "temp_mva_wr_forecast": {},
    "temp_mva_bus": {},
    "temp_mva_bus_forecast": {},
    "thermal_stress": {},
    "thermal_stress_forecast": {},
    "nonlinear_weather": {},
    "nonlinear_weather_forecast": {},
    "delayed_mva_pv": {},
    "delayed_mva_pv_forecast": {},
    "growth_tracking": {},
}

ONLINE_WINDOW_H = settings.pipeline.online_window_h
PARTITION_COLS = {"year", "month", "day"}
KEY_COLUMNS = ["load_profile", "weather_zone", "obs_ts"]
ENTITY_COLUMNS = ["load_profile", "weather_zone"]
PV_DUPLICATE_WEATHER_COLS: dict[str, set[str]] = {}


def _normalize_obs_ts(values: pd.Series) -> pd.Series:
    """Normalize timestamps to tz-naive UTC for window comparisons."""
    return pd.to_datetime(values, utc=True, errors="coerce").dt.tz_convert(None)


def _filter_online_window(df: pd.DataFrame, lower: pd.Timestamp, cutoff: pd.Timestamp) -> pd.DataFrame:
    """Keep only rows inside the configured online serving window."""
    return df[(df["obs_ts"] >= lower) & (df["obs_ts"] <= cutoff)].copy()


def _dedupe_for_merge(df: pd.DataFrame, key_columns: list[str], source_name: str) -> pd.DataFrame:
    """Collapse duplicate merge keys, preferring the row with the most usable values."""
    duplicate_mask = df.duplicated(subset=key_columns, keep=False)
    duplicate_rows = int(duplicate_mask.sum())
    if duplicate_rows == 0:
        return df

    value_cols = [c for c in df.columns if c not in key_columns and c != "synced_at"]
    value_frame = df[value_cols]
    populated_score = value_frame.notna().sum(axis=1)
    numeric_frame = value_frame.apply(pd.to_numeric, errors="coerce")
    nonzero_score = numeric_frame.fillna(0).ne(0).sum(axis=1)

    scored = df.copy()
    scored["_merge_quality_score"] = populated_score + nonzero_score
    scored = scored.sort_values(key_columns + ["_merge_quality_score"])
    deduped = scored.drop_duplicates(subset=key_columns, keep="last")
    deduped = deduped.drop(columns=["_merge_quality_score"])

    logger.warning(
        "  %s: collapsed %s duplicate source rows to %s rows before MERGE",
        source_name,
        f"{duplicate_rows:,}",
        f"{len(deduped):,}",
    )
    return deduped


def _drop_invalid_merge_keys(df: pd.DataFrame, key_columns: list[str], source_name: str) -> pd.DataFrame:
    """Drop rows that cannot be merged into the online store key."""
    missing_key_mask = df[key_columns].isna().any(axis=1)
    missing_key_rows = int(missing_key_mask.sum())
    if missing_key_rows == 0:
        return df

    logger.warning(
        "  %s: dropping %s rows with null merge keys before MERGE",
        source_name,
        f"{missing_key_rows:,}",
    )
    return df.loc[~missing_key_mask].copy()


def sync_to_sql() -> int:
    """
    Read the configured online window of features from every ADLS consumption partition and
    bulk-MERGE into ml.features_online.

    Returns:
        Number of rows in the online store after sync.
    """
    end = datetime.now(timezone.utc)
    start = end - pd.Timedelta(hours=ONLINE_WINDOW_H + 1)
    start_str = start.strftime("%Y-%m-%d")
    end_str = end.strftime("%Y-%m-%d")

    logger.info(f"sync_to_sql: reading features for {start_str} -> {end_str}")

    cutoff = pd.Timestamp(end).tz_localize(None)
    lower = cutoff - pd.Timedelta(hours=ONLINE_WINDOW_H)
    zone_context = pd.DataFrame(
        {
            "load_profile": pd.Series(dtype="object"),
            "weather_zone": pd.Series(dtype="object"),
            "obs_ts": pd.Series(dtype="datetime64[ns]"),
        }
    )

    for fs_name, col_renames in FEATURE_SETS.items():
        path = f"consumption/{fs_name}"
        df = read_parquet(path, start=start_str, end=end_str)
        if df.empty:
            logger.warning(f"  No data for {fs_name} - skipping")
            continue

        df["obs_ts"] = _normalize_obs_ts(df["obs_ts"])
        df = df.drop(columns=[c for c in PARTITION_COLS if c in df.columns])
        df = df.drop(columns=[c for c in PV_DUPLICATE_WEATHER_COLS.get(fs_name, set()) if c in df.columns])

        if col_renames:
            df = df.rename(columns=col_renames)

        df = _filter_online_window(df, lower, cutoff)
        if df.empty:
            logger.warning(f"  No in-window rows for {fs_name} - skipping")
            continue

        missing_entity_cols = [col for col in ENTITY_COLUMNS if col not in df.columns]
        if missing_entity_cols:
            if zone_context.empty:
                logger.debug(f"  {fs_name}: no profile/zone context yet - deferring broadcast")
                continue
            context = zone_context.drop_duplicates().copy()
            context["obs_ts"] = pd.to_datetime(context["obs_ts"])
            join_cols = ["obs_ts"] + [col for col in ENTITY_COLUMNS if col in df.columns]
            df = context.merge(df, on=join_cols, how="left")

        df = _drop_invalid_merge_keys(df, KEY_COLUMNS, fs_name)
        if df.empty:
            logger.warning(f"  No valid-key rows for {fs_name} - skipping")
            continue

        zone_context = pd.concat(
            [zone_context, df[KEY_COLUMNS]],
            ignore_index=True,
        ).drop_duplicates()

        df = _dedupe_for_merge(df, KEY_COLUMNS, fs_name)
        df["synced_at"] = cutoff

        logger.info(f"  Syncing {len(df):,} rows from {fs_name} to ml.features_online")
        bulk_merge(
            df=df,
            target_table=settings.schema.features_online,
            key_columns=KEY_COLUMNS,
        )

    if zone_context.empty:
        logger.warning("sync_to_sql: no feature data found - nothing synced")
        return 0

    execute_sql(
        f"DELETE FROM {settings.schema.features_online} "
        f"WHERE obs_ts < DATEADD(hour, -{ONLINE_WINDOW_H}, GETUTCDATE())"
    )

    live_rows = len(zone_context)
    logger.info(f"  sync_to_sql complete: {live_rows:,} rows live in online store")
    return live_rows


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-8s %(message)s")
    sync_to_sql()
