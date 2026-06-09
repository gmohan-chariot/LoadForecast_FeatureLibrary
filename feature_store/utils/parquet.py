"""
feature_store/utils/parquet.py
-------------------------------
Partition path helpers for ADLS Parquet writes.
"""

from __future__ import annotations
import pandas as pd


def add_date_partition_columns(df: pd.DataFrame, ts_col: str = "obs_ts") -> pd.DataFrame:
    """
    Add year, month, day integer columns derived from ts_col.
    Used as Parquet partition keys.
    """
    df = df.copy()
    ts = pd.to_datetime(df[ts_col])
    df["year"]  = ts.dt.year
    df["month"] = ts.dt.month
    df["day"]   = ts.dt.day
    return df


def build_adls_curated_path(table_name: str) -> str:
    """Return the ADLS path for a curated table."""
    return f"curated/{table_name}"


def build_adls_consumption_path(feature_set_name: str) -> str:
    """Return the ADLS path for a consumption feature set."""
    return f"consumption/{feature_set_name}"
