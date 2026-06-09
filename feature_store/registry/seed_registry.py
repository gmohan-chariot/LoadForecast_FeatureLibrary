"""
feature_store/registry/seed_registry.py
-----------------------------------------
Seeds ml.feature_set_registry (12 rows) and ml.feature_registry (96 rows)
from config/feature_sets.yaml via MERGE upsert.

TWO-TABLE DESIGN:
  Step 1 — upsert each feature SET into ml.feature_set_registry
            (load_profile, adls_path, schedule etc live here)
  Step 2 — upsert each FEATURE into ml.feature_registry
            (category, dtype, description etc live here)
            FK to feature_set_registry is enforced by the DB.

WHEN TO RUN:
  Day 0      — run once after schema.sql to populate both registry tables
  New feature — run again after updating feature_sets.yaml; safe to re-run
                (MERGE upsert — no duplicates, existing rows updated)

USAGE:
  python -m feature_store.registry.seed_registry            # write to SQL
  python -m feature_store.registry.seed_registry --dry-run  # preview only
  python -m feature_store.registry.seed_registry --validate  # counts, no DB

DEPLOYMENT SEQUENCE:
  1. sqlcmd ... -i feature_store/registry/schema.sql    (create tables)
  2. python -m feature_store.registry.seed_registry      (populate registry)
  3. python -m pipelines.curated_to_consumption.run_all --incremental
     (materialise features; updates last_materialised in feature_set_registry)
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
logger = logging.getLogger("seed_registry")


# ── Category mapping — inferred from feature set name ─────────────────────
CATEGORY_MAP = {
    "weather_weighted_wr_bus": "Weather Weighting",
    "weather_weighted_pv":     "Weather Weighting",
    "cyclic_features":         "Cyclic Features",
    "calendar_features":       "Calendar Features",
    "load_lags_pv":            "Lag & Moving Averages",
    "temp_lags_wr_bus":        "Lag & Moving Averages",
    "temp_mva_wr":             "Lag & Moving Averages",
    "temp_mva_bus":            "Lag & Moving Averages",
    "thermal_stress":          "Thermal Stress",
    "nonlinear_weather":       "Non-linear Weather Features",
    "delayed_mva_pv":          "Lag & Moving Averages",
    "growth_tracking":         "Growth Tracking",
}


def _build_tags(fs_name: str, feat: dict, profiles: list) -> str:
    tags = set()
    tags.update(p.lower() for p in profiles)
    cat = CATEGORY_MAP.get(fs_name, "").lower().replace(" ", "-").replace("&", "")
    if cat:
        tags.add(cat)
    name = feat.get("name", "").lower()
    if "temp"    in name: tags.add("temperature")
    if "wind"    in name: tags.add("wind")
    if "rh"      in name or "humidity" in name: tags.add("humidity")
    if "precip"  in name: tags.add("precipitation")
    if "cloud"   in name: tags.add("cloud")
    if "ghi"     in name: tags.add("irradiance")
    if "sin"     in name or "cos" in name: tags.add("cyclic")
    if "lag"     in name: tags.add("lag")
    if "mva"     in name or "ma4" in name: tags.add("moving-average")
    if "hdd"     in name or "cdd" in name: tags.add("degree-days")
    if "holiday" in name: tags.add("holiday")
    if "epoch"   in name or "premises" in name: tags.add("growth")
    return ", ".join(sorted(tags))


def load_yaml(yaml_path: Path) -> dict:
    with open(yaml_path, encoding="utf-8") as f:
        return yaml.safe_load(f)


def build_records(data: dict) -> tuple[list[dict], list[dict]]:
    """
    Parse feature_sets.yaml and return two flat lists:
      set_records   — one dict per feature set  → ml.feature_set_registry
      feat_records  — one dict per feature      → ml.feature_registry
    """
    set_records  = []
    feat_records = []

    for fs_name, fs in data["feature_sets"].items():
        profiles      = fs.get("load_profile", [])
        profile_str   = "/".join(profiles)
        source_tables = ", ".join(fs.get("source_tables", []))
        index_cols    = ", ".join(fs.get("index_columns", ["obs_ts"]))
        version       = fs.get("version", 1)

        set_records.append({
            "feature_set":      fs_name,
            "version":          version,
            "load_profile":     profile_str,
            "source_layer":     fs.get("source_layer", "consumption"),
            "source_tables":    source_tables,
            "adls_path":        fs.get("target_path", f"consumption/{fs_name}"),
            "index_columns":    index_cols,
            "pipeline_script":  fs.get("pipeline_script", ""),
            "refresh_schedule": fs.get("refresh_schedule", "0 2 * * *"),
            "grain":            fs.get("grain", "hourly"),
            "notes":            (fs.get("notes") or "").strip(),
        })

        for feat in fs.get("features", []):
            feat_records.append({
                "feature_name": feat["name"],
                "feature_set":  fs_name,
                "version":      version,
                "category":     CATEGORY_MAP.get(fs_name, "Other"),
                "dtype":        str(feat.get("dtype", "float")),
                "unit":         feat.get("unit", "") or "",
                "nullable":     feat.get("nullable", True),
                "description":  feat.get("description", "") or "",
                "tags":         _build_tags(fs_name, feat, profiles),
            })

    return set_records, feat_records


def validate(set_records: list[dict], feat_records: list[dict]) -> None:
    """Print feature counts by set, profile, and category. No DB needed."""
    from collections import Counter
    by_set      = Counter(r["feature_set"] for r in feat_records)
    by_profile  = Counter()
    by_category = Counter(r["category"]    for r in feat_records)

    for r in feat_records:
        for p in r["feature_set"].split("_"):   # crude; use set records
            pass
    # get profile from set_records
    profile_map = {s["feature_set"]: s["load_profile"] for s in set_records}
    by_profile  = Counter()
    for r in feat_records:
        for p in profile_map.get(r["feature_set"], "").split("/"):
            if p:
                by_profile[p] += 1

    print(f"\n{'═'*55}")
    print(f"  feature_sets.yaml — {len(set_records)} sets, {len(feat_records)} features")
    print(f"{'═'*55}")
    print("\n  Feature sets (→ ml.feature_set_registry):")
    for fs_name, s in {s["feature_set"]: s for s in set_records}.items():
        count = by_set[fs_name]
        print(f"    {fs_name:<35} {count:>3} features  [{s['load_profile']}]")
    print("\n  By load profile:")
    for p, count in sorted(by_profile.items()):
        print(f"    {p:<10} {count:>3} features")
    print("\n  By category (→ ml.feature_registry):")
    for cat, count in sorted(by_category.items()):
        print(f"    {cat:<35} {count:>3} features")
    print()


def seed(
    set_records:  list[dict],
    feat_records: list[dict],
    dry_run:      bool = False,
) -> tuple[int, int]:
    """
    Upsert all feature set and feature records.

    Returns:
        (sets_upserted, features_upserted)
    """
    if not dry_run:
        from feature_store.registry.registry import upsert_feature_set, upsert_feature

    logger.info(
        f"{'DRY RUN — ' if dry_run else ''}"
        f"Seeding {len(set_records)} feature sets "
        f"and {len(feat_records)} features..."
    )

    # ── Step 1: feature SET registry ─────────────────────────────────────
    logger.info("  Step 1 — ml.feature_set_registry")
    for s in set_records:
        if dry_run:
            logger.info(
                f"    [DRY RUN] would upsert set: {s['feature_set']} "
                f"[{s['load_profile']}]"
            )
        else:
            upsert_feature_set(
                feature_set      = s["feature_set"],
                version          = s["version"],
                load_profile     = s["load_profile"],
                source_layer     = s["source_layer"],
                source_tables    = s["source_tables"],
                adls_path        = s["adls_path"],
                index_columns    = s["index_columns"],
                pipeline_script  = s["pipeline_script"],
                refresh_schedule = s["refresh_schedule"],
                grain            = s["grain"],
                notes            = s["notes"],
            )
            logger.info(f"    ✓ {s['feature_set']}  [{s['load_profile']}]")

    # ── Step 2: individual feature registry ───────────────────────────────
    logger.info("  Step 2 — ml.feature_registry")
    current_set = None
    for r in feat_records:
        if r["feature_set"] != current_set:
            current_set = r["feature_set"]
            logger.info(f"    Feature set: {current_set}")
        if dry_run:
            logger.info(
                f"      [DRY RUN] would upsert: {r['feature_name']} "
                f"({r['dtype']}, {r['category']})"
            )
        else:
            upsert_feature(
                feature_name = r["feature_name"],
                feature_set  = r["feature_set"],
                version      = r["version"],
                category     = r["category"],
                dtype        = r["dtype"],
                unit         = r["unit"],
                nullable     = r["nullable"],
                description  = r["description"],
                tags         = r["tags"],
            )
            logger.info(f"      ✓ {r['feature_name']}")

    return len(set_records), len(feat_records)


def main():
    parser = argparse.ArgumentParser(
        description="Seed ml.feature_set_registry + ml.feature_registry from feature_sets.yaml"
    )
    parser.add_argument("--dry-run",  action="store_true",
                        help="Preview without writing to Azure SQL")
    parser.add_argument("--validate", action="store_true",
                        help="Show feature counts and exit (no DB connection)")
    parser.add_argument("--yaml", default="config/feature_sets.yaml",
                        help="Path to feature_sets.yaml")
    args = parser.parse_args()

    yaml_path = Path(args.yaml)
    if not yaml_path.exists():
        logger.error(f"Not found: {yaml_path}")
        sys.exit(1)

    data = load_yaml(yaml_path)
    set_records, feat_records = build_records(data)

    if args.validate:
        validate(set_records, feat_records)
        return

    n_sets, n_feats = seed(set_records, feat_records, dry_run=args.dry_run)

    logger.info(f"{'═'*55}")
    if args.dry_run:
        logger.info(f"DRY RUN complete — {n_sets} sets, {n_feats} features would be upserted")
        logger.info("Run without --dry-run to write to Azure SQL")
    else:
        logger.info(f"Seed complete:")
        logger.info(f"  ml.feature_set_registry  → {n_sets} rows upserted")
        logger.info(f"  ml.feature_registry       → {n_feats} rows upserted")
        logger.info(
            "Next: python -m pipelines.curated_to_consumption.run_all --incremental"
        )


if __name__ == "__main__":
    main()
