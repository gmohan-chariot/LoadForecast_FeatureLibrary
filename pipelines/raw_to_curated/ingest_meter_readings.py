"""
pipelines/raw_to_curated/ingest_meter_readings.py
--------------------------------------------------
Reads raw HOURLY meter readings from Azure SQL and writes Parquet to ADLS Gen2.

IN-MEMORY CLEANSING ONLY (not persisted as a separate step):
  1. Cast read_ts → datetime (obs_ts)
  2. Drop rows where meter_read_kwh is null (genuine missing reads, not zeros)
  3. Forward-fill remaining nulls within each meter (max 1 hour)

No outlier removal, no gap interpolation, no clamping.

Grain:   HOURLY  (obs_ts = top of each hour)
Refresh: Daily at 02:00 UTC
"""

from __future__ import annotations
import argparse
import logging
from datetime import date, timedelta, datetime

import pandas as pd

from config.settings import settings
from feature_store.utils.adls import write_parquet
from feature_store.utils.parquet import add_date_partition_columns, build_adls_curated_path
from feature_store.utils.sql import read_sql, read_sql_in_chunks

logger = logging.getLogger(__name__)
READ_CHUNK_SIZE = 50000


def ingest_meter_readings(start: str, end: str) -> int:
    """
    Read raw hourly meter readings, apply minimal in-memory cleansing,
    and write Parquet to ADLS Gen2 /curated/meter_readings/.

    Args:
        start: Start date YYYY-MM-DD (inclusive).
        end:   End date YYYY-MM-DD (inclusive).

    Returns:
        Number of rows written.
    """
    logger.info(f"ingest_meter_readings: {start} → {end}")

    start_dt = datetime.strptime(start, "%Y-%m-%d")
    end_dt   = datetime.strptime(end,   "%Y-%m-%d").replace(
                    hour=23, minute=59, second=59)
    start_date = start_dt.date()
    end_date = end_dt.date()

    # ── 1. Read raw data ───────────────────────────────────────────────────
    logger.info("  Preflight: counting raw meter rows for requested date window")
    count_df = read_sql(
        f"""
        SELECT COUNT(*) AS row_count
        FROM   {settings.schema.raw_meter_table}
        WHERE  usagedate >= ? AND usagedate <= ?
        """,
        params=[start_date, end_date],
    )
    row_count = int(count_df.iloc[0]["row_count"]) if not count_df.empty else 0
    logger.info(f"  Preflight: {row_count:,} raw rows matched {start} -> {end}")

    logger.info(f"  SQL read: loading raw meter rows into pandas in chunks of {READ_CHUNK_SIZE:,}")
    query = f"""
        SELECT premiseid AS meter_id,
               cust_profile,
               weatherzone AS weather_zone,
               utilityzone,
               dateadd(hour,hourofday,cast(usagedate as datetime))           AS obs_ts,
               Import_kWh as meter_read_kwh ,
               Import_kWh as Import_HourlykWh,
               Export_kWh as  Export_HourlykWh
        FROM   {settings.schema.raw_meter_table}
        WHERE  usagedate >= ? AND usagedate <= ?
        """
    chunks = []
    rows_loaded = 0
    for chunk_idx, chunk in enumerate(
        read_sql_in_chunks(query, params=[start_date, end_date], chunksize=READ_CHUNK_SIZE),
        start=1,
    ):
        chunk_rows = len(chunk)
        rows_loaded += chunk_rows
        chunks.append(chunk)
        if row_count:
            pct = min(100.0, (rows_loaded / row_count) * 100)
            logger.info(
                f"  SQL read: chunk {chunk_idx} loaded {chunk_rows:,} rows "
                f"({rows_loaded:,}/{row_count:,}, {pct:.1f}%)"
            )
        else:
            logger.info(
                f"  SQL read: chunk {chunk_idx} loaded {chunk_rows:,} rows "
                f"({rows_loaded:,} total)"
            )

    df = pd.concat(chunks, ignore_index=True) if chunks else pd.DataFrame()
    logger.info(f"  SQL read complete: {len(df):,} rows returned")

    if df.empty:
        logger.warning("ingest_meter_readings: no data returned for window")
        return 0

    # ── 2. In-memory cleansing (not persisted separately) ──────────────────

    logger.info("  Cleansing: casting timestamps and filtering null meter reads")

    # 2a. Cast obs_ts to datetime
    df["obs_ts"] = pd.to_datetime(df["obs_ts"])

    # 2b. Drop rows with null meter_read_kwh (missing reads, not zero consumption)
    before = len(df)
    df = df.dropna(subset=["meter_read_kwh"])
    dropped = before - len(df)
    if dropped:
        logger.info(f"  Dropped {dropped:,} rows with null meter_read_kwh")

    logger.info("  Cleansing: sorting and forward-filling numeric columns per meter")

    # 2c. Forward-fill remaining nulls within each meter (max 1 hour)
    numeric_cols = df.select_dtypes(include="number").columns.tolist()
    df = df.sort_values(["meter_id", "obs_ts"])
    df[numeric_cols] = (
        df.groupby("meter_id")[numeric_cols]
        .transform(lambda s: s.ffill(limit=settings.pipeline.ffill_meter_h))
    )

    # ── 3. Partition and write ─────────────────────────────────────────────
    logger.info("  ADLS write: partitioning meter readings for parquet output")
    df = add_date_partition_columns(df, ts_col="obs_ts")
    path = build_adls_curated_path("meter_readings")
    write_parquet(df, path, partition_cols=["year", "month", "day"])

    logger.info(f"ingest_meter_readings: wrote {len(df):,} rows → {path}")
    return len(df)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)-8s %(message)s")
    parser = argparse.ArgumentParser()
    parser.add_argument("--start", required=True)
    parser.add_argument("--end",   required=True)
    args = parser.parse_args()
    ingest_meter_readings(args.start, args.end)
