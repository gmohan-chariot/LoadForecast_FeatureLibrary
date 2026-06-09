"""
pipelines/curated_to_consumption/run_all.py
--------------------------------------------
Daily orchestrator — runs all ingestion and feature pipelines in dependency order.

Refresh cadence : DAILY at 02:00 UTC (triggered by ADF or cron)
Data grain      : HOURLY (obs_ts = top of each hour)

Dependency order:
  1. Ingestion (raw → curated)
       ingest_weather, ingest_meter_readings  — must complete before any feature pipeline
  2. Deterministic features (no upstream consumption dependency)
       cyclic_features, calendar_features, growth_tracking
  3. Weather-weighted features (depends on curated data)
       weather_weighted_wr_bus, weather_weighted_pv
  4. Load lags PV (depends on curated meter data)
       load_lags_pv
  5. Features depending on weather_weighted_wr_bus
       temp_lags_wr_bus, temp_mva_wr, temp_mva_bus, thermal_stress
  6. Features depending on weather_weighted_wr_bus + cyclic_features
       nonlinear_weather
  7. Features depending on weather_weighted_pv
       delayed_mva_pv
  8. Online sync (consumption → ml.features_online)
  9. Catalog regeneration

NOTE: Vue inference pipelines are NOT triggered here.
      They run independently and consume ml.features_online directly via SQL.

Usage:
    python run_all.py --incremental                         # rolling meter-ready lag window
    python run_all.py --late-load-incremental               # late meter repair window
    python run_all.py --start 2024-01-01 --end 2024-12-31  # full backfill
    python run_all.py --incremental --dry-run               # validate without writing
    python run_all.py --incremental --skip-ingestion        # feature pipelines only
    python run_all.py --incremental --feature-sets cyclic_features calendar_features
"""

from __future__ import annotations

import argparse
import logging
import sys

import pandas as pd
from datetime import date, timedelta
from typing import List, Optional

# ── Ingestion ──────────────────────────────────────────────────────────────
from pipelines.raw_to_curated.ingest_weather         import ingest_weather
from pipelines.raw_to_curated.ingest_weather_forecast import ingest_weather_forecast
from pipelines.raw_to_curated.ingest_meter_readings  import ingest_meter_readings
from config.settings import settings

# ── Feature pipelines ──────────────────────────────────────────────────────
from pipelines.curated_to_consumption.cyclic_encoding   import CyclicFeaturesSet
from pipelines.curated_to_consumption.calendar_features import CalendarFeaturesSet
from pipelines.curated_to_consumption.growth_tracking   import GrowthTrackingSet
from pipelines.curated_to_consumption.weather_weighted     import WeatherWeightedWRBUS
from pipelines.curated_to_consumption.weather_weighted_pv  import WeatherWeightedPV
from pipelines.curated_to_consumption.weather_weighted_forecast import (
    WeatherWeightedWRBUSForecast,
    WeatherWeightedPVForecast,
)
from pipelines.curated_to_consumption.lag_features_pv   import LoadLagsPV
from pipelines.curated_to_consumption.temp_lags         import TempLagsWRBUS
from pipelines.curated_to_consumption.temp_lags_forecast import TempLagsWRBUSForecast
from pipelines.curated_to_consumption.temp_mva_wr       import TempMVA_WR
from pipelines.curated_to_consumption.temp_mva_wr_forecast import TempMVA_WR_Forecast
from pipelines.curated_to_consumption.temp_mva_bus      import TempMVA_BUS
from pipelines.curated_to_consumption.temp_mva_bus_forecast import TempMVA_BUS_Forecast
from pipelines.curated_to_consumption.thermal_stress    import ThermalStressSet
from pipelines.curated_to_consumption.thermal_stress_forecast import ThermalStressForecastSet
from pipelines.curated_to_consumption.nonlinear_weather import NonlinearWeatherSet
from pipelines.curated_to_consumption.nonlinear_weather_forecast import NonlinearWeatherForecastSet
from pipelines.curated_to_consumption.delayed_mva_pv    import DelayedMVA_PV
from pipelines.curated_to_consumption.delayed_mva_pv_forecast import DelayedMVA_PV_Forecast

# ── Online sync & catalog ──────────────────────────────────────────────────
from pipelines.online_sync.sync_to_sql  import sync_to_sql
from catalog_ui.generate_catalog        import generate as generate_catalog
from feature_store.utils.adls import read_parquet
from feature_store.utils.sql import read_sql

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)-8s %(name)s — %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("run_all")


# ── Pipeline registry (execution order) ────────────────────────────────────
INGESTION_STEPS = [
    ("ingest_weather",         ingest_weather),
    ("ingest_weather_forecast", ingest_weather_forecast),
    ("ingest_meter_readings",  ingest_meter_readings),
]

PIPELINE_ORDER = [
    # Step 2 — deterministic, no upstream consumption dependency
    ("cyclic_features",        CyclicFeaturesSet),
    ("calendar_features",      CalendarFeaturesSet),
    ("growth_tracking",        GrowthTrackingSet),
    # Step 3 — weighted weather (depends on curated)
    ("weather_weighted_wr_bus", WeatherWeightedWRBUS),
    ("weather_weighted_pv",     WeatherWeightedPV),
    ("weather_weighted_wr_bus_forecast", WeatherWeightedWRBUSForecast),
    ("weather_weighted_pv_forecast",     WeatherWeightedPVForecast),
    # Step 4 — load lags (depends on curated)
    ("load_lags_pv",           LoadLagsPV),
    # Step 5 — temp lags / MVA (depends on weather_weighted_wr_bus)
    ("temp_lags_wr_bus",       TempLagsWRBUS),
    ("temp_lags_wr_bus_forecast", TempLagsWRBUSForecast),
    ("temp_mva_wr",            TempMVA_WR),
    ("temp_mva_wr_forecast",   TempMVA_WR_Forecast),
    ("temp_mva_bus",           TempMVA_BUS),
    ("temp_mva_bus_forecast",  TempMVA_BUS_Forecast),
    ("thermal_stress",         ThermalStressSet),
    ("thermal_stress_forecast", ThermalStressForecastSet),
    # Step 6 — non-linear (depends on weather_weighted_wr_bus + cyclic_features)
    ("nonlinear_weather",      NonlinearWeatherSet),
    ("nonlinear_weather_forecast", NonlinearWeatherForecastSet),
    # Step 7 — delayed MVA PV (depends on weather_weighted_pv)
    ("delayed_mva_pv",         DelayedMVA_PV),
    ("delayed_mva_pv_forecast", DelayedMVA_PV_Forecast),
]

ALL_FEATURE_SET_NAMES = [name for name, _ in PIPELINE_ORDER]
METER_REQUIRED_FORECAST_FEATURE_SET_NAMES = {
    "weather_weighted_wr_bus_forecast",
    "weather_weighted_pv_forecast",
    "temp_lags_wr_bus_forecast",
    "temp_mva_wr_forecast",
    "temp_mva_bus_forecast",
    "thermal_stress_forecast",
    "nonlinear_weather_forecast",
    "delayed_mva_pv_forecast",
}
LOAD_IMPACTED_FEATURE_SET_NAMES = [
    "growth_tracking",
    "weather_weighted_wr_bus",
    "weather_weighted_pv",
    "weather_weighted_wr_bus_forecast",
    "weather_weighted_pv_forecast",
    "load_lags_pv",
    "temp_lags_wr_bus",
    "temp_lags_wr_bus_forecast",
    "temp_mva_wr",
    "temp_mva_wr_forecast",
    "temp_mva_bus",
    "temp_mva_bus_forecast",
    "thermal_stress",
    "thermal_stress_forecast",
    "nonlinear_weather",
    "nonlinear_weather_forecast",
    "delayed_mva_pv",
    "delayed_mva_pv_forecast",
]
LATE_LOAD_INGESTION_STEP_NAMES = {"ingest_meter_readings"}


def latest_available_meter_date() -> Optional[date]:
    """Return the latest usage date currently present in the raw meter table."""
    df = read_sql(
        f"""
        SELECT MAX(usagedate) AS latest_meter_date
        FROM   {settings.schema.raw_meter_table}
        WHERE  Import_kWh IS NOT NULL
        """
    )
    if df.empty or df.iloc[0]["latest_meter_date"] is None:
        return None
    return pd.to_datetime(df.iloc[0]["latest_meter_date"]).date()


def meter_data_available_through(end: str) -> tuple[bool, Optional[date]]:
    """Check whether raw meter data is available through the requested end date."""
    requested_end = date.fromisoformat(end)
    latest_meter_date = latest_available_meter_date()
    return latest_meter_date is not None and latest_meter_date >= requested_end, latest_meter_date


def incremental_target_date(lag_days: Optional[int] = None, today: Optional[date] = None) -> str:
    """Return the latest date expected to have complete meter data."""
    if lag_days is None:
        lag_days = settings.pipeline.meter_data_lag_days
    if lag_days < 1:
        raise ValueError("lag_days must be at least 1")
    today = today or date.today()
    return (today - timedelta(days=lag_days)).isoformat()


def incremental_target_window(
    lag_days: Optional[int] = None,
    max_lag_days: Optional[int] = None,
    today: Optional[date] = None,
) -> tuple[str, str]:
    """Return the rolling lag window to reprocess for late-arriving meter data."""
    if lag_days is None:
        lag_days = settings.pipeline.meter_data_lag_days
    if max_lag_days is None:
        max_lag_days = settings.pipeline.meter_data_max_lag_days
    if lag_days < 1:
        raise ValueError("lag_days must be at least 1")
    if max_lag_days < lag_days:
        raise ValueError("max_lag_days must be greater than or equal to lag_days")
    today = today or date.today()
    start = today - timedelta(days=max_lag_days)
    end = today - timedelta(days=lag_days)
    return start.isoformat(), end.isoformat()


# ── Orchestrator ────────────────────────────────────────────────────────────

def run(
    start: str,
    end: str,
    feature_sets: Optional[List[str]] = None,
    triggered_by: str = "scheduler",
    dry_run: bool = False,
    skip_ingestion: bool = False,
    ingestion_step_names: Optional[set[str]] = None,
) -> dict:
    """
    Run ingestion + all (or selected) feature pipelines for the given window.

    Args:
        start:          YYYY-MM-DD start date (inclusive).
        end:            YYYY-MM-DD end date (inclusive).
        feature_sets:   Optional list of feature set names to run. None = run all.
        triggered_by:   'scheduler' | 'manual' | 'backfill'
        dry_run:        If True, reads and transforms but does NOT write to ADLS/SQL.
        skip_ingestion: If True, skip the raw→curated step (e.g. already run today).

    Returns:
        Dict {step_name: rows_written | 'SKIPPED' | 'FAILED' | 'DRY_RUN:<n>'}
    """
    results: dict = {}
    selected_ingestion_steps = [
        (name, fn) for name, fn in INGESTION_STEPS
        if ingestion_step_names is None or name in ingestion_step_names
    ]

    logger.info(
        f"Daily pipeline | {start} → {end} | triggered_by={triggered_by}"
        + (" | DRY RUN" if dry_run else "")
    )
    logger.info(
        "NOTE: Vue inference pipelines run independently — "
        "they read ml.features_online directly via SQL."
    )

    # ── Meter data availability guard ──────────────────────────────────────
    try:
        meter_ready, latest_meter_date = meter_data_available_through(end)
    except Exception as exc:
        logger.error(f"  ✗ Meter data availability check failed: {exc}")
        results["meter_data_preflight"] = "FAILED"
        return results

    if not meter_ready:
        latest_msg = latest_meter_date.isoformat() if latest_meter_date else "none"
        logger.info(
            "Meter data is not available through the requested end date. "
            f"requested_end={end}; latest_meter_date={latest_msg}. "
            "Skipping this run so downstream features are not materialized from incomplete data."
        )
        results["meter_data_preflight"] = f"SKIPPED:latest_meter_date={latest_msg}"
        for step_name, _ in selected_ingestion_steps:
            results[step_name] = "SKIPPED"
        for step_name, _ in PIPELINE_ORDER:
            if feature_sets is None or step_name in feature_sets:
                results[step_name] = "SKIPPED"
        results["online_sync"] = "SKIPPED"
        results["catalog"] = "SKIPPED"
        return results

    results["meter_data_preflight"] = f"READY:latest_meter_date={latest_meter_date.isoformat()}"

    # ── Step 1: Ingestion (raw → curated) ──────────────────────────────────
    if not skip_ingestion:
        logger.info(f"{'─' * 60}")
        logger.info("Step 1 — Ingestion: raw → curated")
        if ingestion_step_names is not None:
            logger.info("  Selected ingestion steps: %s", ", ".join(sorted(ingestion_step_names)))
        if not selected_ingestion_steps:
            logger.info("  No ingestion steps selected")
        for step_name, ingest_fn in selected_ingestion_steps:
            logger.info(f"  Running: {step_name}")
            if dry_run:
                logger.info(f"  [{step_name}] DRY RUN — skipping write")
                results[step_name] = "DRY_RUN"
                continue
            try:
                rows = ingest_fn(start, end)
                results[step_name] = rows
                logger.info(f"  ✓ {step_name}: {rows:,} rows")
            except Exception as exc:
                logger.error(f"  ✗ {step_name} FAILED: {exc}")
                results[step_name] = "FAILED"
                logger.error("  Aborting — ingestion failure prevents downstream pipelines.")
                return results
    else:
        logger.info("Step 1 — Ingestion: SKIPPED (--skip-ingestion flag set)")
        for step_name, _ in selected_ingestion_steps:
            results[step_name] = "SKIPPED"

    # ── Step 2-7: Feature pipelines (curated → consumption) ────────────────
    logger.info(f"{'─' * 60}")
    logger.info(f"Steps 2-7 — Feature materialisation: curated → consumption ({len(PIPELINE_ORDER)} pipelines)")

    to_run = [
        (name, cls) for name, cls in PIPELINE_ORDER
        if feature_sets is None or name in feature_sets
    ]

    meter_available_for_window = True
    if any(name in METER_REQUIRED_FORECAST_FEATURE_SET_NAMES for name, _ in to_run):
        meter_window = read_parquet("curated/meter_readings", columns=["obs_ts"], start=start, end=end)
        meter_available_for_window = not meter_window.empty
        if not meter_available_for_window:
            logger.warning(
                "  No meter data found for the requested window. "
                "Skipping forecast feature sets that require meter-based weights."
            )

    for step_name, FeatureSetClass in to_run:
        if step_name in METER_REQUIRED_FORECAST_FEATURE_SET_NAMES and not meter_available_for_window:
            logger.info(f"  Skipping: {step_name} (meter data unavailable for {start} -> {end})")
            results[step_name] = "SKIPPED"
            continue
        logger.info(f"  Running: {step_name}")
        try:
            fs = FeatureSetClass()
            if dry_run:
                source = fs.read_source(start, end)
                result_df = fs.transform(source)
                errors = fs.validate(result_df)
                if errors:
                    logger.warning(f"  [{step_name}] validation warnings: {errors}")
                n = len(result_df) if result_df is not None else 0
                logger.info(f"  [{step_name}] DRY RUN — would write {n:,} rows")
                results[step_name] = f"DRY_RUN:{n}"
            else:
                rows = fs.materialize(start, end, triggered_by=triggered_by)
                results[step_name] = rows
                logger.info(f"  ✓ {step_name}: {rows:,} rows")
        except Exception as exc:
            logger.error(f"  ✗ {step_name} FAILED: {exc}")
            results[step_name] = "FAILED"

    # ── Step 8: Online sync ────────────────────────────────────────────────
    if not dry_run and any(isinstance(v, int) for v in results.values()):
        logger.info(f"{'─' * 60}")
        logger.info("Step 8 — Online sync: consumption → ml.features_online")
        try:
            rows_synced = sync_to_sql()
            results["online_sync"] = rows_synced
            logger.info(f"  ✓ online_sync: {rows_synced:,} rows in ml.features_online")
        except Exception as exc:
            logger.warning(f"  ⚠ online_sync failed (non-fatal): {exc}")
            results["online_sync"] = "FAILED"
    else:
        results["online_sync"] = "SKIPPED"

    # ── Step 9: Catalog regeneration ──────────────────────────────────────
    if not dry_run and any(isinstance(v, int) for v in results.values()):
        logger.info(f"{'─' * 60}")
        logger.info("Step 9 — Catalog regeneration")
        try:
            catalog_path = generate_catalog()
            logger.info(f"  ✓ Feature catalog updated → {catalog_path}")
            results["catalog"] = str(catalog_path)
        except Exception as exc:
            logger.warning(f"  ⚠ Catalog generation failed (non-fatal): {exc}")
            results["catalog"] = "FAILED"
    else:
        results["catalog"] = "SKIPPED"

    # ── Summary ────────────────────────────────────────────────────────────
    logger.info(f"{'═' * 60}")
    logger.info("Pipeline run complete:")
    total_rows = 0
    for name, result in results.items():
        if isinstance(result, int):
            total_rows += result
            logger.info(f"  ✓  {name:<35}  {result:>10,} rows")
        else:
            icon = "✗" if "FAILED" in str(result) else "~"
            logger.info(f"  {icon}  {name:<35}  {result}")
    logger.info(f"  {'─' * 48}")
    logger.info(f"  Total rows written: {total_rows:,}")

    return results


# ── CLI entry point ────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(
        description="Load Forecasting Feature Store — Daily Orchestrator"
    )
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--start",       help="Start date YYYY-MM-DD")
    mode.add_argument("--incremental", action="store_true",
                      help="Run the rolling meter-ready lag window")
    mode.add_argument("--late-load-incremental", action="store_true",
                      help="Recalculate load-impacted features over the rolling late-arrival window")

    parser.add_argument("--end",           help="End date YYYY-MM-DD (required with --start)")
    parser.add_argument("--feature-sets",  nargs="+", choices=ALL_FEATURE_SET_NAMES,
                        metavar="FEATURE_SET",
                        help="Run specific feature sets only (default: all)")
    parser.add_argument("--triggered-by",  default="scheduler",
                        choices=["scheduler", "manual", "backfill", "late_load"])
    parser.add_argument("--dry-run",       action="store_true",
                        help="Read and transform without writing to ADLS/SQL")
    parser.add_argument("--skip-ingestion", action="store_true",
                        help="Skip raw-to-curated ingestion (use if already ingested today)")
    parser.add_argument("--lag-days", type=int, default=None,
                        help="Override METER_DATA_LAG_DAYS for --incremental window end")
    parser.add_argument("--max-lag-days", type=int, default=None,
                        help="Override METER_DATA_MAX_LAG_DAYS for --incremental window start")

    args = parser.parse_args()

    selected_feature_sets = args.feature_sets
    ingestion_step_names = None
    triggered_by = args.triggered_by

    if args.incremental or args.late_load_incremental:
        start, end = incremental_target_window(
            lag_days=args.lag_days,
            max_lag_days=args.max_lag_days,
        )
        if args.late_load_incremental:
            if args.feature_sets:
                invalid = sorted(set(args.feature_sets) - set(LOAD_IMPACTED_FEATURE_SET_NAMES))
                if invalid:
                    parser.error(
                        "--late-load-incremental can only run load-impacted feature sets; "
                        f"invalid: {', '.join(invalid)}"
                    )
            selected_feature_sets = args.feature_sets or LOAD_IMPACTED_FEATURE_SET_NAMES
            ingestion_step_names = LATE_LOAD_INGESTION_STEP_NAMES
            if triggered_by == "scheduler":
                triggered_by = "late_load"
    else:
        if not args.end:
            parser.error("--end is required when --start is specified")
        start, end = args.start, args.end

    results = run(
        start          = start,
        end            = end,
        feature_sets   = selected_feature_sets,
        triggered_by   = triggered_by,
        dry_run        = args.dry_run,
        skip_ingestion = args.skip_ingestion,
        ingestion_step_names = ingestion_step_names,
    )

    if any("FAILED" in str(v) for v in results.values()):
        sys.exit(1)


if __name__ == "__main__":
    main()
