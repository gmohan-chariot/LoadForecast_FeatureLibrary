"""
pipelines/raw_to_curated/ingest_weather.py
------------------------------------------
Reads raw HOURLY weather observations from Azure SQL and writes Parquet to ADLS Gen2.

IN-MEMORY CLEANSING ONLY (not persisted as a separate step):
  1. Cast ObsTime → datetime (obs_ts)
  2. Strip trailing '%' from Cloud_Cover and convert to float fraction 0–1
  3. Forward-fill missing numeric values per station (max 2 hours)
  4. Derive Clear_Sky_GHI and Cloudy_Sky_GHI from station ZIPs + Cloud_Cover

No outlier removal or interpolation. GHI is derived here because it is station
weather context needed by downstream PV features.
Weather station weighting (WA_*) is computed downstream in the consumption pipeline.

Grain:   HOURLY  (obs_ts = top of each hour)
Refresh: Daily at 02:00 UTC (incremental — yesterday's data under normal operation)
"""

from __future__ import annotations
import logging
from datetime import date, timedelta

import pandas as pd

from config.settings import settings
from feature_store.utils.adls import write_parquet
from feature_store.utils.parquet import add_date_partition_columns, build_adls_curated_path
from feature_store.utils.sql import read_sql
from pipelines.raw_to_curated.solar_ghi import (
    add_clear_and_cloudy_sky_ghi,
    build_station_locations,
)

logger = logging.getLogger(__name__)

# Columns that may contain a '%' suffix in the source system
PERCENT_COLS = ["Cloud_Cover"]


def _read_station_zip_mapping() -> pd.DataFrame:
    return read_sql(
        f"""
        SELECT DISTINCT
               [Weather Zone] AS weather_zone,
               [weather station] AS station_id,
               [zip code] AS station_zip
        FROM   {settings.schema.weather_station_mapping_table}
        WHERE  [weather station] IS NOT NULL
          AND  [zip code] IS NOT NULL
        """
    )


def ingest_weather(start: str, end: str) -> int:
    """
    Read raw hourly weather observations, apply minimal in-memory cleansing,
    and write Parquet to ADLS Gen2 /curated/weather_observations/.

    Args:
        start: Start date YYYY-MM-DD (inclusive).
        end:   End date YYYY-MM-DD (inclusive).

    Returns:
        Number of rows written.
    """
    logger.info(f"ingest_weather: {start} → {end}")

    # ── 1. Read raw data ───────────────────────────────────────────────────
    # df = read_sql(
    #     f"""
    #     SELECT station_id,
    #            weather_zone,
    #            dateadd(hour, hour,cast(date as datetime))      AS obs_ts,
    #            Temp,
    #            Dew_Point,
    #            Wind_Speed,
    #            Wind_Dir,
    #            RH,
    #            Cloud_Cover,
    #            Precip,
    #            Wind_Chill,
    #            Heat_Index
    #     FROM   {settings.schema.raw_weather_table}
    #     WHERE  ObsTime BETWEEN ? AND ?
    #     ORDER  BY station_id, ObsTime
    #     """,
    #     params=[start, end + " 23:59:59"],
    # )

    df = read_sql(
        f"""SELECT distinct  region as  station_id,
                    weatherzone as weather_zone,
                    dateadd(hour, hour,cast(date as datetime))      AS obs_ts,
                    Temp_F as Temp,
                    Dew_Point_F as Dew_Point,
                    Wind_Speed_mph as Wind_Speed,
                    Wind_Dir ,
                    RH,
                    Cloud_Cover,
                    Precip_in as Precip,
                    Wind_Chill_F as Wind_Chill,
                    Heat_Index_F as Heat_Index,
                    pull_date
                FROM   {settings.schema.raw_weather_table} ws
                join 
            -- Map weather zones and stations to zip codes
            (SELECT 
                Customer_Zip_Code, 
                [Weather Zone] AS weatherzone, 
                x.[weather station] AS weatherstation 
            FROM {settings.schema.weather_station_mapping_table} x 
            JOIN {settings.schema.nearest_weather_station_mapping_table} y 
                ON (x.[zip code] = y.[nearest_weather_station_zip])) wz
                on ws.Region=wz.weatherstation
            WHERE  dateadd(hour, hour,cast(date as datetime)) BETWEEN ? AND ?
            ORDER  BY station_id, dateadd(hour, hour,cast(date as datetime))
        """,
        params=[pd.to_datetime(start), pd.to_datetime(end) + pd.Timedelta(days=1) - pd.Timedelta(seconds=1)],
    )

    if df.empty:
        logger.warning("ingest_weather: no data returned for window")
        return 0

    # ── 2. In-memory cleansing (not persisted separately) ──────────────────

    # 2a. Cast obs_ts to datetime
    df["obs_ts"] = pd.to_datetime(df["obs_ts"])

    # 2b. Strip '%' from Cloud_Cover and convert to fraction 0–1
    for col in PERCENT_COLS:
        if col in df.columns:
            df[col] = (
                df[col]
                .astype(str)
                .str.replace("%", "", regex=False)
                .str.strip()
                .replace("nan", pd.NA)
                .pipe(pd.to_numeric, errors="coerce")
                .div(100)          # 75 → 0.75
            )
            logger.debug(f"  Stripped % from {col}, converted to fraction 0–1")

    # 2c. Forward-fill missing values per station (max 2 hours)
    numeric_cols = df.select_dtypes(include="number").columns.tolist()
    df = df.sort_values(["station_id", "obs_ts"])
    df[numeric_cols] = (
        df.groupby("station_id")[numeric_cols]
        .transform(lambda s: s.ffill(limit=settings.pipeline.ffill_weather_h))
    )

    station_locations = build_station_locations(_read_station_zip_mapping())
    df = add_clear_and_cloudy_sky_ghi(df, station_locations)

    # ── 3. Partition and write ─────────────────────────────────────────────
    df = add_date_partition_columns(df, ts_col="obs_ts")
    path = build_adls_curated_path("weather_observations")
    write_parquet(df, path, partition_cols=["year", "month", "day"])

    logger.info(f"ingest_weather: wrote {len(df):,} rows → {path}")
    return len(df)


if __name__ == "__main__":
    import sys
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-8s %(message)s")
    if len(sys.argv) >= 3:
        ingest_weather(sys.argv[1], sys.argv[2])
    else:
        yesterday = (date.today() - timedelta(days=1)).isoformat()
        ingest_weather(yesterday, yesterday)
