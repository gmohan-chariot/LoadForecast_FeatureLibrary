"""
feature_store/registry/migrate_online_store.py
------------------------------------------------
Compares columns declared in config/feature_sets.yaml against the actual
columns in ml.features_online and ALTER TABLEs any that are missing.

Run this AFTER adding a new feature set to feature_sets.yaml and BEFORE
the next pipeline run. It is the only step needed to extend ml.features_online
when new features are added.

USAGE:
    # Preview what would change — no writes
    python -m feature_store.registry.migrate_online_store --dry-run

    # Apply missing columns
    python -m feature_store.registry.migrate_online_store

HOW IT WORKS:
    1. Reads config/feature_sets.yaml to get the full declared feature list
    2. Reads INFORMATION_SCHEMA.COLUMNS for ml.features_online from Azure SQL
    3. Computes the set difference (declared - existing)
    4. Runs ALTER TABLE ml.features_online ADD [col] FLOAT NULL for each missing column
       (nullable columns — safe to add to a live production table)

DTYPE MAPPING:
    float  → FLOAT NULL
    int    → INT NULL
    bool   → TINYINT NULL   (0/1 — consistent with existing calendar feature columns)

NOTE ON PROFILE-GRAIN COLUMNS:
    ml.features_online is keyed by load_profile, weather_zone, obs_ts. WR/BUS
    and PV rows can therefore share feature column names safely; this script
    adds only the declared feature names from feature_sets.yaml.
"""

from __future__ import annotations
import argparse
import logging
import sys
from pathlib import Path

import yaml

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)-8s %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("migrate_online_store")

# SQL types for each YAML dtype
DTYPE_MAP = {
    "float":   "FLOAT",
    "int":     "INT",
    "bool":    "TINYINT",
    "boolean": "TINYINT",
    "str":     "NVARCHAR(128)",
}

def get_existing_columns() -> set[str]:
    """Return lowercase column names currently in ml.features_online."""
    from feature_store.utils.sql import read_sql
    df = read_sql("""
        SELECT LOWER(COLUMN_NAME) AS col
        FROM   INFORMATION_SCHEMA.COLUMNS
        WHERE  TABLE_SCHEMA = 'ml'
          AND  TABLE_NAME   = 'features_online'
    """)
    return set(df["col"].tolist())


def get_declared_columns(yaml_path: Path) -> list[tuple[str, str]]:
    """
    Return (column_name, sql_dtype) for every feature declared in
    feature_sets.yaml.
    """
    with open(yaml_path, encoding="utf-8") as f:
        data = yaml.safe_load(f)

    cols = []
    seen = set()  # deduplicate (cyclic/calendar features appear once in the table)

    for fs_name, fs in data["feature_sets"].items():
        for feat in fs.get("features", []):
            raw_name = feat["name"]
            dtype    = str(feat.get("dtype", "float")).lower()
            sql_type = DTYPE_MAP.get(dtype, "FLOAT")

            if raw_name.lower() not in seen:
                seen.add(raw_name.lower())
                cols.append((raw_name, sql_type))

    return cols


def migrate(yaml_path: Path, dry_run: bool = False) -> int:
    """
    Add any columns that are declared in feature_sets.yaml but missing
    from ml.features_online.

    Returns:
        Number of columns added (or that would be added in dry-run mode).
    """
    logger.info("Reading declared features from feature_sets.yaml...")
    declared = get_declared_columns(yaml_path)

    logger.info("Reading existing columns from ml.features_online...")
    existing = get_existing_columns()

    missing = [
        (name, dtype) for name, dtype in declared
        if name.lower() not in existing
    ]

    if not missing:
        logger.info("ml.features_online is up to date — no new columns needed.")
        return 0

    logger.info(
        f"{'DRY RUN — ' if dry_run else ''}"
        f"{len(missing)} column(s) to add to ml.features_online:"
    )

    if not dry_run:
        from feature_store.utils.sql import execute_sql

    for col_name, sql_type in missing:
        stmt = f"ALTER TABLE ml.features_online ADD [{col_name}] {sql_type} NULL;"
        logger.info(f"  {stmt}")
        if not dry_run:
            try:
                execute_sql(stmt)
                logger.info(f"  ✓ added [{col_name}]")
            except Exception as e:
                logger.error(f"  ✗ failed [{col_name}]: {e}")
                raise

    if dry_run:
        logger.info("\nDry run complete — no changes made.")
        logger.info("Run without --dry-run to apply the ALTER TABLE statements.")
    else:
        logger.info(
            f"\n✓ ml.features_online updated — {len(missing)} column(s) added."
        )
        logger.info(
            "Next steps:\n"
            "  1. Add the new feature set to FEATURE_SETS in sync_to_sql.py\n"
            "  2. python -m feature_store.registry.seed_registry\n"
            "  3. python -m pipelines.curated_to_consumption.run_all --incremental"
        )

    return len(missing)


def main():
    parser = argparse.ArgumentParser(
        description="Add missing columns to ml.features_online from feature_sets.yaml"
    )
    parser.add_argument(
        "--dry-run", action="store_true",
        help="Print ALTER TABLE statements without executing them",
    )
    parser.add_argument(
        "--yaml", default="config/feature_sets.yaml",
        help="Path to feature_sets.yaml (default: config/feature_sets.yaml)",
    )
    args = parser.parse_args()

    yaml_path = Path(args.yaml)
    if not yaml_path.exists():
        logger.error(f"feature_sets.yaml not found at: {yaml_path}")
        sys.exit(1)

    migrate(yaml_path, dry_run=args.dry_run)


if __name__ == "__main__":
    main()
