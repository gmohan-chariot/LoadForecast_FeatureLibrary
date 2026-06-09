"""
feature_store/utils/adls.py
---------------------------
ADLS Gen2 helpers: read and write Parquet using adlfs + pyarrow.

The read_parquet function uses pyarrow.parquet.ParquetDataset with an
explicit filesystem object rather than passing abfs:// URLs to pd.read_parquet.
This avoids a known path resolution bug in older adlfs/pyarrow versions where
partition sub-paths are incorrectly resolved as being outside the base directory.

Data scientists can also access ADLS directly without this package:
    import adlfs, pandas as pd
    fs = adlfs.AzureBlobFileSystem(account_name="...", account_key="...")
    df = pd.read_parquet(
        "features/consumption/weather_weighted_wr_bus/",
        filesystem=fs,
        filters=[("obs_ts", ">=", "2024-01-01")])
    # Note: pass the path WITHOUT the abfs:// prefix when using filesystem=
"""

from __future__ import annotations
import logging
from typing import List, Optional

import pandas as pd

logger = logging.getLogger(__name__)

# Module-level cached filesystem instance
_FS = None


def _get_filesystem():
    """Return a cached adlfs AzureBlobFileSystem instance."""
    global _FS
    if _FS is not None:
        return _FS

    try:
        import adlfs
    except ImportError:
        raise ImportError("adlfs is required: pip install adlfs")

    from config.settings import settings
    cfg = settings.adls

    kwargs = {"account_name": cfg.account_name}
    if cfg.use_managed_identity:
        from azure.identity import ManagedIdentityCredential
        kwargs["credential"] = ManagedIdentityCredential()
    elif cfg.account_key:
        kwargs["account_key"] = cfg.account_key
    elif cfg.sas_token:
        kwargs["sas_token"] = cfg.sas_token
    else:
        from azure.identity import DefaultAzureCredential
        kwargs["credential"] = DefaultAzureCredential()

    _FS = adlfs.AzureBlobFileSystem(**kwargs)
    return _FS


def _container_path(path: str) -> str:
    """
    Return the path relative to the storage account root.
    e.g. 'consumption/cyclic_features' -> 'features/consumption/cyclic_features'
    This is the correct format when passing paths to pyarrow with filesystem=.
    """
    from config.settings import settings
    container = settings.adls.container
    # Strip leading slash if present
    path = path.lstrip("/")
    return f"{container}/{path}"


def _read_partitioned_date_window(
    full_path: str,
    fs,
    columns: Optional[List[str]],
    start: str,
    end: str,
    ts_col: str,
) -> pd.DataFrame:
    """Read date-partitioned parquet files while allowing schemas to evolve."""
    import pyarrow.parquet as pq

    start_ts = pd.Timestamp(start)
    end_ts = pd.Timestamp(end) + pd.Timedelta("23h59m59s")
    partition_cols = {"year", "month", "day"}
    requested = list(columns) if columns else None
    requested_file_cols = (
        [c for c in requested if c not in partition_cols]
        if requested is not None
        else None
    )

    frames = []
    for dt in pd.date_range(start_ts.normalize(), end_ts.normalize(), freq="D"):
        partition_path = f"{full_path}/year={dt.year}/month={dt.month}/day={dt.day}"
        for file_path in fs.glob(f"{partition_path}/*.parquet"):
            schema_names = pq.ParquetFile(file_path, filesystem=fs).schema.names
            if requested_file_cols is None:
                read_cols = schema_names
            else:
                read_cols = [c for c in requested_file_cols if c in schema_names]

            table = pq.read_table(file_path, filesystem=fs, columns=read_cols or None)
            df = table.to_pandas()

            if requested_file_cols is not None:
                for col in requested_file_cols:
                    if col not in df.columns:
                        df[col] = pd.NA

            df["year"] = dt.year
            df["month"] = dt.month
            df["day"] = dt.day
            frames.append(df)

    if not frames:
        return pd.DataFrame(columns=requested or None)

    df = pd.concat(frames, ignore_index=True, sort=False)
    if ts_col in df.columns:
        obs_ts = pd.to_datetime(df[ts_col], errors="coerce")
        df = df.loc[(obs_ts >= start_ts) & (obs_ts <= end_ts)].copy()
        df[ts_col] = obs_ts.loc[df.index]

    if requested is not None:
        for col in requested:
            if col not in df.columns:
                df[col] = pd.NA
        df = df[requested]
    return df


def read_parquet(
    path: str,
    columns: Optional[List[str]] = None,
    start: Optional[str] = None,
    end: Optional[str] = None,
    ts_col: str = "obs_ts",
) -> pd.DataFrame:
    """
    Read Parquet files from ADLS Gen2 using pyarrow.parquet.ParquetDataset.

    Uses filesystem= with a plain container-relative path rather than
    abfs:// URLs to avoid partition path resolution errors in adlfs/pyarrow.

    Args:
        path:     Path within the ADLS container,
                  e.g. 'consumption/weather_weighted_wr_bus'.
        columns:  Optional list of columns to read (projection pushdown).
        start:    Optional start date YYYY-MM-DD for row filter.
        end:      Optional end date YYYY-MM-DD for row filter.
        ts_col:   Timestamp column name for date filtering.

    Returns:
        pandas DataFrame, empty if path does not exist.
    """
    import pyarrow.parquet as pq

    fs        = _get_filesystem()
    full_path = _container_path(path)

    if start and end:
        try:
            df = _read_partitioned_date_window(full_path, fs, columns, start, end, ts_col)
            logger.debug(f"read_parquet: {len(df):,} rows from {path}")
            return df
        except FileNotFoundError:
            logger.warning(f"read_parquet: path not found — {full_path}")
            return pd.DataFrame()
        except Exception as e:
            logger.warning(
                "read_parquet partition-window read failed for %s; falling back to dataset read: %s",
                path,
                e,
            )

    # Build filters list for pyarrow predicate pushdown
    filters = []
    if start:
        filters.append((ts_col, ">=", pd.Timestamp(start)))
    if end:
        filters.append((ts_col, "<=", pd.Timestamp(end) + pd.Timedelta("23h59m59s")))

    try:
        dataset = pq.ParquetDataset(
            full_path,
            filesystem=fs,
            filters=filters if filters else None,
        )
        table = dataset.read(columns=columns)
        df    = table.to_pandas()
        logger.debug(f"read_parquet: {len(df):,} rows from {path}")
        return df

    except FileNotFoundError:
        logger.warning(f"read_parquet: path not found — {full_path}")
        return pd.DataFrame()

    except Exception as e:
        # Re-raise with cleaner message if it is the known path bug
        msg = str(e)
        if "outside base dir" in msg:
            logger.error(
                f"read_parquet path resolution error for '{path}'. "
                f"Ensure adlfs >= 2024.2.0 and pyarrow >= 15.0.0. "
                f"Original error: {e}"
            )
        else:
            logger.error(f"read_parquet failed for {path}: {e}")
        raise


def write_parquet(
    df: pd.DataFrame,
    path: str,
    partition_cols: Optional[List[str]] = None,
) -> None:
    """
    Write a DataFrame to ADLS Gen2 as partitioned Parquet.

    When partition columns are provided, matching partition directories are
    deleted before the new files are written. This makes reruns for the same
    day idempotent: the prior partition contents are replaced instead of
    accumulating duplicate files.

    Args:
        df:             DataFrame to write.
        path:           Target path within the ADLS container,
                        e.g. 'consumption/cyclic_features'.
        partition_cols: Columns to partition by, e.g. ['year', 'month', 'day'].
    """
    if df.empty:
        logger.warning(f"write_parquet: empty DataFrame — nothing written to {path}")
        return

    import pyarrow as pa
    import pyarrow.parquet as pq

    fs        = _get_filesystem()
    full_path = _container_path(path)

    table = pa.Table.from_pandas(df, preserve_index=False)

    pq.write_to_dataset(
        table,
        root_path=full_path,
        partition_cols=partition_cols or [],
        filesystem=fs,
        existing_data_behavior="delete_matching",
    )
    logger.debug(f"write_parquet: {len(df):,} rows -> {path}")


def write_text(text: str, path: str, encoding: str = "utf-8") -> None:
    """
    Write a text file into ADLS Gen2 / Blob Storage.

    Args:
        text:     Text content to upload.
        path:     Target path within the ADLS container,
                  e.g. 'catalog/feature_catalog.html'.
        encoding: Text encoding for upload.
    """
    fs = _get_filesystem()
    full_path = _container_path(path)

    parent = full_path.rsplit("/", 1)[0]
    if parent:
        fs.makedirs(parent, exist_ok=True)

    with fs.open(full_path, "wb") as f:
        f.write(text.encode(encoding))

    logger.debug(f"write_text: {len(text):,} chars -> {path}")
