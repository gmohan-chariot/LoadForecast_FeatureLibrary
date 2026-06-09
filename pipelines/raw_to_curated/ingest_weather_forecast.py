"""
pipelines/raw_to_curated/ingest_weather_forecast.py
---------------------------------------------------
Reads raw HOURLY weather forecast observations from Azure SQL and writes
Parquet to ADLS Gen2.

This mirrors ingest_weather.py so forecast weather can flow through the same
curated and consumption layers as actual weather, but into distinct paths.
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

PERCENT_COLS = ["Cloud_Cover"]


def _read_forecast_station_zip_mapping() -> pd.DataFrame:
    return read_sql(
        f"""
        SELECT DISTINCT
               [Weather Zone] AS weather_zone,
               [Weather Station Code] AS station_id,
               [zip code] AS station_zip
        FROM   {settings.schema.weather_station_mapping_table}
        WHERE  [Weather Station Code] IS NOT NULL
          AND  [zip code] IS NOT NULL
        """
    )


def ingest_weather_forecast(start: str, end: str) -> int:
    """
    Read raw hourly weather forecast observations, apply minimal in-memory
    cleansing, and write Parquet to ADLS Gen2 /curated/weather_forecast_observations/.
    """
    logger.info(f"ingest_weather_forecast: {start} -> {end}")

    start_dt = pd.to_datetime(start)
    end_dt = pd.to_datetime(end) + pd.Timedelta(days=1) - pd.Timedelta(seconds=1)

    df = read_sql(
        f"""
        WITH latest_snapshot AS (
            SELECT
                ws.region AS station_id,
                wz.weatherzone AS weather_zone,
                ws.LocalTime AS obs_ts,
                ws.Temp,
                ws.DewPoint AS Dew_Point,
                ws.WindSpeed_mph AS Wind_Speed,
                ws.WindDir AS Wind_Dir,
                CE_ST_LF.fn_RelativeHumidity(ws.Temp, ws.DewPoint) AS RH,
                ws.Cloud_Cover,
                ws.Precip,
                CE_ST_LF.fn_WindChillF(ws.Temp, ws.WindSpeed_mph) AS Wind_Chill,
                CE_ST_LF.fn_HeatIndexF(
                    ws.Temp,
                    CE_ST_LF.fn_RelativeHumidity(ws.Temp, ws.DewPoint)
                ) AS Heat_Index,
                ws.pull_date,
                ROW_NUMBER() OVER (
                    PARTITION BY ws.Region, ws.LocalTime
                    ORDER BY CAST(ws.Forecast_Date AS datetime) DESC, ws.pull_date DESC
                ) AS rn
            FROM   {settings.schema.raw_weather_forecast_table} ws
            JOIN (
                SELECT
                    Customer_Zip_Code,
                    [Weather Zone] AS weatherzone,
                    x.[weather station] AS weatherstation,
                    x.[Weather Station Code] AS weatherstationcode
                FROM {settings.schema.weather_station_mapping_table} x
                JOIN {settings.schema.nearest_weather_station_mapping_table} y
                  ON x.[zip code] = y.[nearest_weather_station_zip]
            ) wz
              ON ws.Region = wz.weatherstationcode
            WHERE ws.LocalTime BETWEEN ? AND ?
        )
        SELECT
            station_id,
            weather_zone,
            obs_ts,
            Temp,
            Dew_Point,
            Wind_Speed,
            Wind_Dir,
            RH,
            Cloud_Cover,
            Precip,
            Wind_Chill,
            Heat_Index,
            pull_date
        FROM latest_snapshot
        WHERE rn = 1
        ORDER BY station_id, obs_ts
        """,
        params=[start_dt, end_dt],
    )

    if df.empty:
        logger.warning("ingest_weather_forecast: no data returned for window")
        return 0

    df["obs_ts"] = pd.to_datetime(df["obs_ts"])

    for col in PERCENT_COLS:
        if col in df.columns:
            df[col] = (
                df[col]
                .astype(str)
                .str.replace("%", "", regex=False)
                .str.strip()
                .replace("nan", pd.NA)
                .pipe(pd.to_numeric, errors="coerce")
                .div(100)
            )

    numeric_cols = df.select_dtypes(include="number").columns.tolist()
    df = df.sort_values(["station_id", "obs_ts"])
    df[numeric_cols] = (
        df.groupby("station_id")[numeric_cols]
        .transform(lambda s: s.ffill(limit=settings.pipeline.ffill_weather_h))
    )

    station_locations = build_station_locations(_read_forecast_station_zip_mapping())
    df = add_clear_and_cloudy_sky_ghi(df, station_locations)

    df = add_date_partition_columns(df, ts_col="obs_ts")
    path = build_adls_curated_path("weather_forecast_observations")
    write_parquet(df, path, partition_cols=["year", "month", "day"])

    logger.info(f"ingest_weather_forecast: wrote {len(df):,} rows -> {path}")
    return len(df)


if __name__ == "__main__":
    import sys

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-8s %(message)s")
    if len(sys.argv) >= 3:
        ingest_weather_forecast(sys.argv[1], sys.argv[2])
    else:
        yesterday = (date.today() - timedelta(days=1)).isoformat()
        ingest_weather_forecast(yesterday, yesterday)
