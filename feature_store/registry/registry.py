"""
feature_store/registry/registry.py
------------------------------------
Read/write helpers for the two-table registry:
  ml.feature_set_registry  — one row per feature set  (12 rows)
  ml.feature_registry      — one row per feature       (96 rows)
  ml.materialisation_log   — audit trail per run

KEY DESIGN:
  load_profile, adls_path, grain, refresh_schedule, materialisation_status
  and last_materialised live on ml.feature_set_registry — NOT on each
  individual feature row.  ml.vw_feature_catalog JOINs both tables when
  the full picture is needed (used by generate_catalog.py).

Called by:
  seed_registry.py   — upsert_feature_set() + upsert_feature()  (Day 0)
  base_feature_set.py — log_materialisation()                    (daily)
"""

from __future__ import annotations
import logging
from datetime import datetime, timezone
from typing import Optional

import pandas as pd

from feature_store.utils.sql import read_sql, execute_sql

logger = logging.getLogger(__name__)


# ── Feature set registry reads ────────────────────────────────────────────

def get_feature_set_info(feature_set: str, version: int = 1) -> Optional[dict]:
    """Return metadata for a single feature set, or None."""
    df = read_sql(
        "SELECT * FROM ml.feature_set_registry "
        "WHERE feature_set = ? AND version = ? AND is_active = 1",
        params=[feature_set, version],
    )
    return df.iloc[0].to_dict() if not df.empty else None


def get_all_feature_sets(active_only: bool = True) -> pd.DataFrame:
    """Return all feature sets as a DataFrame."""
    where = "WHERE is_active = 1" if active_only else ""
    return read_sql(
        f"SELECT * FROM ml.feature_set_registry {where} "
        "ORDER BY feature_set"
    )


# ── Feature registry reads ────────────────────────────────────────────────

def get_feature(feature_name: str, version: int = 1) -> Optional[dict]:
    """
    Return metadata for a single feature joined with its feature set.
    Uses ml.vw_feature_catalog which JOINs both registry tables.
    Returns None if not found.
    """
    df = read_sql(
        "SELECT * FROM ml.vw_feature_catalog "
        "WHERE feature_name = ? AND version = ?",
        params=[feature_name, version],
    )
    return df.iloc[0].to_dict() if not df.empty else None


def get_all_features(active_only: bool = True) -> pd.DataFrame:
    """
    Return all features joined with their feature set metadata.
    Uses ml.vw_feature_catalog — load_profile, adls_path etc resolved by JOIN.
    """
    return read_sql(
        "SELECT * FROM ml.vw_feature_catalog "
        "ORDER BY feature_set, feature_name"
    )


def get_features_for_set(feature_set: str, version: int = 1) -> pd.DataFrame:
    """Return all features belonging to a feature set."""
    return read_sql(
        "SELECT * FROM ml.feature_registry "
        "WHERE feature_set = ? AND version = ? AND is_active = 1",
        params=[feature_set, version],
    )


# ── Feature set registry writes ───────────────────────────────────────────

def upsert_feature_set(
    feature_set:      str,
    version:          int,
    load_profile:     str,
    source_layer:     str,
    source_tables:    str,
    adls_path:        str,
    index_columns:    str,
    pipeline_script:  str  = "",
    refresh_schedule: str  = "0 2 * * *",
    grain:            str  = "hourly",
    notes:            str  = "",
) -> None:
    """Insert or update a row in ml.feature_set_registry."""
    execute_sql(
        """
        MERGE ml.feature_set_registry AS target
        USING (SELECT ? AS feature_set, ? AS version) AS source
        ON (target.feature_set = source.feature_set
            AND target.version = source.version)
        WHEN MATCHED THEN
            UPDATE SET
                load_profile      = ?,
                source_layer      = ?,
                source_tables     = ?,
                adls_path         = ?,
                index_columns     = ?,
                pipeline_script   = ?,
                refresh_schedule  = ?,
                grain             = ?,
                notes             = ?
        WHEN NOT MATCHED THEN
            INSERT (feature_set, version, load_profile, source_layer,
                    source_tables, adls_path, index_columns,
                    pipeline_script, refresh_schedule, grain, notes)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
        """,
        params=[
            # USING
            feature_set, version,
            # UPDATE
            load_profile, source_layer, source_tables, adls_path,
            index_columns, pipeline_script, refresh_schedule, grain, notes,
            # INSERT
            feature_set, version, load_profile, source_layer, source_tables,
            adls_path, index_columns, pipeline_script, refresh_schedule, grain, notes,
        ],
    )


# ── Feature registry writes ───────────────────────────────────────────────

def upsert_feature(
    feature_name: str,
    feature_set:  str,
    version:      int,
    category:     str,
    dtype:        str,
    unit:         str  = "",
    nullable:     bool = True,
    description:  str  = "",
    tags:         str  = "",
) -> None:
    """
    Insert or update a single feature in ml.feature_registry.
    The feature set must already exist in ml.feature_set_registry
    (FK constraint) — call upsert_feature_set() first.

    Note: load_profile, adls_path, grain etc are NOT passed here.
    They belong to the feature set, not the feature.
    """
    execute_sql(
        """
        MERGE ml.feature_registry AS target
        USING (SELECT ? AS feature_name, ? AS feature_set, ? AS version) AS source
        ON (target.feature_name = source.feature_name
            AND target.feature_set = source.feature_set
            AND target.version     = source.version)
        WHEN MATCHED THEN
            UPDATE SET
                category    = ?,
                dtype       = ?,
                unit        = ?,
                nullable    = ?,
                description = ?,
                tags        = ?
        WHEN NOT MATCHED THEN
            INSERT (feature_name, feature_set, version,
                    category, dtype, unit, nullable, description, tags)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?);
        """,
        params=[
            # USING
            feature_name, feature_set, version,
            # UPDATE
            category, dtype, unit, int(nullable), description, tags,
            # INSERT
            feature_name, feature_set, version,
            category, dtype, unit, int(nullable), description, tags,
        ],
    )


# ── Materialisation status ────────────────────────────────────────────────

def update_materialisation_status(
    feature_set:       str,
    status:            str,
    rows_written:      int              = 0,
    last_materialised: Optional[datetime] = None,
) -> None:
    """
    Update materialisation_status, last_materialised, and rows_last_written
    on ml.feature_set_registry for the given feature set.
    """
    ts = last_materialised or datetime.now(timezone.utc)
    execute_sql(
        """
        UPDATE ml.feature_set_registry
        SET    materialisation_status = ?,
               last_materialised      = ?,
               rows_last_written      = ?
        WHERE  feature_set = ? AND is_active = 1
        """,
        params=[status, ts, rows_written, feature_set],
    )


# ── Materialisation log ───────────────────────────────────────────────────

def log_materialisation(
    feature_set:      str,
    status:           str,
    rows_written:     int,
    duration_seconds: float,
    triggered_by:     str = "scheduler",
    error_message:    str = "",
) -> None:
    """
    Append a row to ml.materialisation_log and update
    ml.feature_set_registry.materialisation_status + last_materialised.

    Called by every feature set pipeline after materialise() completes.
    """
    now = datetime.now(timezone.utc)
    execute_sql(
        """
        INSERT INTO ml.materialisation_log
            (feature_set, run_status, triggered_by, run_end,
             duration_seconds, rows_written, error_message)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        """,
        params=[
            feature_set, status, triggered_by, now,
            round(duration_seconds, 2), rows_written, error_message or "",
        ],
    )
    update_materialisation_status(
        feature_set,
        status,
        rows_written      = rows_written,
        last_materialised = now if status == "SUCCESS" else None,
    )
    logger.debug(
        f"log_materialisation: {feature_set} → {status} "
        f"({rows_written:,} rows, {duration_seconds:.1f}s)"
    )
