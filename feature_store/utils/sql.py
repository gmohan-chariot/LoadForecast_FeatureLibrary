"""
feature_store/utils/sql.py
--------------------------
Azure SQL helpers: read, write, bulk upsert (MERGE), truncate-and-load.
All functions use pyodbc under the hood.

Data scientists can also connect directly without this package:
    import pyodbc, pandas as pd
    conn = pyodbc.connect("DRIVER={ODBC Driver 18 for SQL Server};SERVER=...;")
    df = pd.read_sql("SELECT * FROM ml.features_online WHERE ...", conn)
"""

from __future__ import annotations
import logging
from datetime import datetime
from typing import Any, Iterator, List, Optional

import pandas as pd

logger = logging.getLogger(__name__)

_CONNECTION = None  # module-level cached connection


def close_sql_connection() -> None:
    """Close and clear the cached pyodbc connection, if one exists."""
    global _CONNECTION
    if _CONNECTION is None:
        return
    try:
        _CONNECTION.close()
    except Exception:
        pass
    finally:
        _CONNECTION = None


def _prepare_bulk_value(value: Any) -> Any:
    """
    Convert pandas/numpy scalars into pyodbc-friendly values for the temp table.
    The temp stage is NVARCHAR-based, so strings/NULLs are the safest common type.
    """
    if pd.isna(value):
        return None
    if isinstance(value, pd.Timestamp):
        return value.isoformat(sep=" ")
    if isinstance(value, datetime):
        return value.isoformat(sep=" ")
    if hasattr(value, "item"):
        value = value.item()
        if value is None:
            return None
        if isinstance(value, datetime):
            return value.isoformat(sep=" ")
    if isinstance(value, bool):
        return "1" if value else "0"
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value)


def _get_connection():
    """Return a cached pyodbc connection, creating it if needed."""
    global _CONNECTION
    if _CONNECTION is not None:
        cursor = None
        try:
            cursor = _CONNECTION.cursor()
            cursor.execute("SELECT 1")
            return _CONNECTION
        except Exception:
            close_sql_connection()
        finally:
            if cursor is not None:
                try:
                    cursor.close()
                except Exception:
                    pass

    try:
        import pyodbc
        from config.settings import settings
        _CONNECTION = pyodbc.connect(settings.sql.connection_string, autocommit=False)
        logger.debug("Azure SQL connection established")
    except ImportError:
        raise ImportError("pyodbc is required: pip install pyodbc")
    return _CONNECTION


def read_sql(query: str, params: Optional[List[Any]] = None) -> pd.DataFrame:
    """
    Execute a SELECT query and return results as a DataFrame.

    Args:
        query:  SQL query string. Use ? for parameter placeholders.
        params: Optional list of parameter values.

    Returns:
        pandas DataFrame.
    """
    conn = _get_connection()
    try:
        df = pd.read_sql(query, conn, params=params or [])
        logger.debug(f"read_sql: {len(df):,} rows")
        return df
    except Exception as e:
        close_sql_connection()
        logger.error(f"read_sql failed: {e}\nQuery: {query[:200]}")
        raise


def read_sql_in_chunks(
    query: str,
    params: Optional[List[Any]] = None,
    chunksize: int = 50000,
) -> Iterator[pd.DataFrame]:
    """
    Execute a SELECT query and yield results in DataFrame chunks.

    Args:
        query:     SQL query string. Use ? for parameter placeholders.
        params:    Optional list of parameter values.
        chunksize: Rows per chunk.

    Yields:
        pandas DataFrame chunks.
    """
    conn = _get_connection()
    try:
        for chunk in pd.read_sql(query, conn, params=params or [], chunksize=chunksize):
            logger.debug(f"read_sql_in_chunks: yielded {len(chunk):,} rows")
            yield chunk
    except Exception as e:
        close_sql_connection()
        logger.error(f"read_sql_in_chunks failed: {e}\nQuery: {query[:200]}")
        raise


def execute_sql(query: str, params: Optional[List[Any]] = None) -> None:
    """Execute a non-SELECT statement (INSERT, UPDATE, DELETE, DDL)."""
    conn = _get_connection()
    cursor = conn.cursor()
    try:
        cursor.execute(query, params or [])
        conn.commit()
    except Exception as e:
        conn.rollback()
        close_sql_connection()
        logger.error(f"execute_sql failed: {e}")
        raise
    finally:
        try:
            cursor.close()
        except Exception:
            pass


def write_sql(
    df: pd.DataFrame,
    table: str,
    if_exists: str = "append",
    chunksize: int = 1000,
) -> None:
    """
    Write a DataFrame to Azure SQL using pandas to_sql.

    Args:
        df:         DataFrame to write.
        table:      Target table name (e.g. 'ml.load_forecast_output').
        if_exists:  'append' | 'replace' | 'fail'.
        chunksize:  Rows per batch.
    """
    try:
        from sqlalchemy import create_engine, text
        from config.settings import settings

        # Build SQLAlchemy connection string from pyodbc string
        conn_str = settings.sql.connection_string
        engine = create_engine(
            f"mssql+pyodbc:///?odbc_connect={conn_str}",
            fast_executemany=True,
        )
        schema, tbl = (table.split(".", 1) + [None])[:2]
        if tbl is None:
            schema, tbl = None, table

        df.to_sql(tbl, engine, schema=schema, if_exists=if_exists,
                  index=False, chunksize=chunksize)
        logger.info(f"write_sql: {len(df):,} rows → {table}")
    except ImportError:
        raise ImportError("sqlalchemy is required: pip install sqlalchemy")


def bulk_merge(
    df: pd.DataFrame,
    target_table: str,
    key_columns: List[str],
) -> int:
    """
    Upsert (MERGE) a DataFrame into an Azure SQL table.
    Inserts new rows, updates existing rows matched on key_columns.

    Returns:
        Number of rows affected.
    """
    if df.empty:
        return 0

    conn = _get_connection()
    cursor = conn.cursor()
    try:
        # Build temp table name
        tmp = f"#tmp_{target_table.replace('.', '_')}_{id(df) % 100000}"
        cols = list(df.columns)

        # Create temp table with same columns
        col_defs = ", ".join(f"[{c}] NVARCHAR(MAX)" for c in cols)
        cursor.execute(f"CREATE TABLE {tmp} ({col_defs})")

        # Bulk insert into temp table
        placeholders = ", ".join(["?" for _ in cols])
        insert_sql = f"INSERT INTO {tmp} VALUES ({placeholders})"
        rows = [
            tuple(_prepare_bulk_value(value) for value in row)
            for row in df.itertuples(index=False, name=None)
        ]
        cursor.fast_executemany = True
        cursor.executemany(insert_sql, rows)

        # Build MERGE statement
        match_clause = " AND ".join(f"target.[{k}] = source.[{k}]" for k in key_columns)
        update_cols = [c for c in cols if c not in key_columns]
        update_set = ", ".join(f"target.[{c}] = source.[{c}]" for c in update_cols)
        insert_cols = ", ".join(f"[{c}]" for c in cols)
        insert_vals = ", ".join(f"source.[{c}]" for c in cols)

        merge_sql = f"""
        MERGE {target_table} AS target
        USING {tmp}            AS source
        ON    ({match_clause})
        WHEN MATCHED THEN
            UPDATE SET {update_set}
        WHEN NOT MATCHED THEN
            INSERT ({insert_cols}) VALUES ({insert_vals});
        """
        cursor.execute(merge_sql)
        rows_affected = cursor.rowcount
        conn.commit()
    except Exception:
        conn.rollback()
        close_sql_connection()
        raise
    finally:
        try:
            cursor.close()
        except Exception:
            pass

    logger.info(f"bulk_merge: {rows_affected:,} rows affected in {target_table}")
    return rows_affected


def truncate_and_load(df: pd.DataFrame, table: str) -> int:
    """Truncate a table then load the full DataFrame into it."""
    execute_sql(f"TRUNCATE TABLE {table}")
    write_sql(df, table, if_exists="append")
    return len(df)
