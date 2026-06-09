"""
pipelines/curated_to_consumption/base_feature_set.py
------------------------------------------------------
Abstract base class for all feature set pipelines.
Every feature set subclasses this and implements read_source() and transform().
"""

from __future__ import annotations
import logging
import time
from abc import ABC, abstractmethod
from typing import List

import pandas as pd

from feature_store.utils.adls import write_parquet
from feature_store.utils.parquet import add_date_partition_columns, build_adls_consumption_path
from feature_store.registry.registry import log_materialisation

logger = logging.getLogger(__name__)


def filter_materialization_window(df: pd.DataFrame, start: str, end: str) -> pd.DataFrame:
    """Keep only rows whose obs_ts falls in the requested materialization window."""
    if df.empty or "obs_ts" not in df.columns:
        return df

    df = df.copy()
    obs_ts = pd.to_datetime(df["obs_ts"], utc=True, errors="coerce").dt.tz_convert(None)
    lower = pd.Timestamp(start)
    upper = pd.Timestamp(end) + pd.Timedelta(days=1) - pd.Timedelta(microseconds=1)
    mask = (obs_ts >= lower) & (obs_ts <= upper)
    df = df.loc[mask].copy()
    df["obs_ts"] = obs_ts.loc[df.index]
    return df


class BaseFeatureSet(ABC):
    """
    Abstract base for all feature set pipelines.

    Subclass must define:
        name        (str)   — matches the key in feature_sets.yaml
        read_source (method) — returns the raw input(s) for transform
        transform   (method) — computes and returns the feature DataFrame
    """

    name: str = ""          # must be overridden

    @abstractmethod
    def read_source(self, start: str, end: str):
        """Read source data for the given date window."""
        ...

    @abstractmethod
    def transform(self, source) -> pd.DataFrame:
        """Compute features from source data. Return a clean DataFrame."""
        ...

    def validate(self, df: pd.DataFrame) -> List[str]:
        """Optional validation. Return list of error strings (empty = OK)."""
        return []

    def materialize(
        self,
        start: str,
        end: str,
        triggered_by: str = "scheduler",
    ) -> int:
        """
        Full pipeline: read → transform → validate → write to ADLS → log.

        Returns:
            Number of rows written.
        """
        t0 = time.time()
        logger.info(f"[{self.name}] materialise {start} → {end}")

        try:
            source = self.read_source(start, end)
            df     = self.transform(source)

            if df is not None and not df.empty:
                df = filter_materialization_window(df, start, end)

            if df is None or df.empty:
                logger.warning(f"[{self.name}] transform returned empty DataFrame")
                log_materialisation(self.name, "SUCCESS", 0,
                                    round(time.time() - t0, 1), triggered_by)
                return 0

            errors = self.validate(df)
            if errors:
                logger.warning(f"[{self.name}] validation warnings: {errors}")

            df    = add_date_partition_columns(df, ts_col="obs_ts")
            path  = build_adls_consumption_path(self.name)
            write_parquet(df, path, partition_cols=["year", "month", "day"])

            rows = len(df)
            duration = round(time.time() - t0, 1)
            log_materialisation(self.name, "SUCCESS", rows, duration, triggered_by)
            logger.info(f"[{self.name}] wrote {rows:,} rows in {duration}s")
            return rows

        except Exception as exc:
            duration = round(time.time() - t0, 1)
            log_materialisation(self.name, "FAILED", 0, duration, triggered_by,
                                error_message=str(exc))
            logger.error(f"[{self.name}] FAILED: {exc}")
            raise
