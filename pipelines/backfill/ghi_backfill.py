"""
Targeted GHI backfill.

This repairs station-level Clear_Sky_GHI and Cloudy_Sky_GHI by rerunning
weather ingestion for a historical window, then rebuilds the PV feature sets
that consume those weather-derived GHI columns.
"""

from __future__ import annotations

import argparse
import logging

from catalog_ui.generate_catalog import generate as generate_catalog
from pipelines.curated_to_consumption.base_feature_set import filter_materialization_window
from pipelines.curated_to_consumption.delayed_mva_pv import DelayedMVA_PV
from pipelines.curated_to_consumption.weather_weighted_pv import WeatherWeightedPV
from pipelines.online_sync.sync_to_sql import sync_to_sql
from pipelines.raw_to_curated.ingest_weather import ingest_weather

logger = logging.getLogger("ghi_backfill")

PV_GHI_FEATURE_SETS = [WeatherWeightedPV, DelayedMVA_PV]


def _dry_run_feature_set(feature_set_cls, start: str, end: str) -> int:
    fs = feature_set_cls()
    source = fs.read_source(start, end)
    df = fs.transform(source)
    if df is not None and not df.empty:
        df = filter_materialization_window(df, start, end)
    errors = fs.validate(df)
    if errors:
        logger.warning("[%s] validation warnings: %s", fs.name, errors)
    return 0 if df is None else len(df)


def backfill_ghi(
    start: str,
    end: str,
    dry_run: bool = False,
    skip_sync: bool = False,
    skip_catalog: bool = False,
) -> dict:
    results: dict = {}

    logger.info("GHI backfill | %s -> %s%s", start, end, " | DRY RUN" if dry_run else "")

    if dry_run:
        results["ingest_weather"] = "DRY_RUN"
    else:
        results["ingest_weather"] = ingest_weather(start, end)

    for feature_set_cls in PV_GHI_FEATURE_SETS:
        fs = feature_set_cls()
        if dry_run:
            rows = _dry_run_feature_set(feature_set_cls, start, end)
            results[fs.name] = f"DRY_RUN:{rows}"
            logger.info("[%s] DRY RUN would write %s rows", fs.name, f"{rows:,}")
        else:
            rows = fs.materialize(start, end, triggered_by="ghi_backfill")
            results[fs.name] = rows
            logger.info("[%s] wrote %s rows", fs.name, f"{rows:,}")

    if dry_run or skip_sync:
        results["online_sync"] = "SKIPPED"
    else:
        results["online_sync"] = sync_to_sql()

    if dry_run or skip_catalog:
        results["catalog"] = "SKIPPED"
    else:
        results["catalog"] = str(generate_catalog())

    return results


def main() -> None:
    parser = argparse.ArgumentParser(description="Backfill weather-derived GHI features")
    parser.add_argument("--start", required=True, help="Start date YYYY-MM-DD")
    parser.add_argument("--end", required=True, help="End date YYYY-MM-DD")
    parser.add_argument("--dry-run", action="store_true", help="Read and transform without writing")
    parser.add_argument("--skip-sync", action="store_true", help="Do not sync consumption rows to SQL")
    parser.add_argument("--skip-catalog", action="store_true", help="Do not regenerate the feature catalog")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-8s %(name)s - %(message)s")
    results = backfill_ghi(
        start=args.start,
        end=args.end,
        dry_run=args.dry_run,
        skip_sync=args.skip_sync,
        skip_catalog=args.skip_catalog,
    )
    logger.info("GHI backfill results: %s", results)


if __name__ == "__main__":
    main()
