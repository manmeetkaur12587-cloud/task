"""
Staging Loader
==============
Loads raw Bhavcopy CSV into the stg_bhavcopy table.

Key design decisions:
  - DELETE-then-INSERT for the target date ➔ guarantees idempotency.
  - Uses pandas for CSV parsing and psycopg2 for bulk COPY (fast loads).
  - Handles column-name variations across different BSE file formats.

Interview talking points:
  - Idempotent: rerunning for the same date produces the same result.
  - Staging table is an exact mirror of raw data — no transformations yet.
  - Handles encoding issues, extra whitespace in column names.
"""

import logging
import os
from datetime import date, datetime
from io import StringIO

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

import sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.pipeline_config import BSE_COLUMN_MAP, DB_CONFIG

logger = logging.getLogger(__name__)

# Columns we INSERT into stg_bhavcopy (excluding id and load_timestamp)
STG_COLUMNS = [
    "sc_code", "sc_name", "sc_group", "sc_type",
    "open_price", "high_price", "low_price", "close_price",
    "last_price", "prev_close", "no_trades", "no_of_shrs",
    "net_turnov", "tdcloindi", "isin_code", "trading_date",
]


def _get_connection():
    return psycopg2.connect(
        host=DB_CONFIG["host"],
        port=DB_CONFIG["port"],
        dbname=DB_CONFIG["database"],
        user=DB_CONFIG["user"],
        password=DB_CONFIG["password"],
    )


def _clean_dataframe(df: pd.DataFrame, trade_date: date) -> pd.DataFrame:
    """
    Normalise raw CSV columns to match the staging table schema.
    """
    # Strip whitespace from column names
    df.columns = df.columns.str.strip()

    # Rename using our mapping (handles BSE column-name variations)
    rename_map = {}
    for raw_col in df.columns:
        mapped = BSE_COLUMN_MAP.get(raw_col.strip().upper())
        if mapped:
            rename_map[raw_col] = mapped
    df = df.rename(columns=rename_map)

    # Add trading_date
    df["trading_date"] = trade_date

    # Keep only the columns we care about
    available = [c for c in STG_COLUMNS if c in df.columns]
    df = df[available]

    # Clean string columns
    for col in df.select_dtypes(include=["object"]).columns:
        df[col] = df[col].astype(str).str.strip()

    # Coerce numeric columns
    numeric_cols = [
        "open_price", "high_price", "low_price", "close_price",
        "last_price", "prev_close", "no_trades", "no_of_shrs", "net_turnov",
    ]
    for col in numeric_cols:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    return df


def load_csv_to_staging(csv_path: str, trade_date: date) -> int:
    """
    Load a single Bhavcopy CSV into stg_bhavcopy.

    1. DELETE existing rows for the trade_date (idempotency).
    2. Parse CSV with pandas.
    3. Bulk INSERT via psycopg2 execute_values.

    Returns:
        Number of rows inserted.
    """
    logger.info("Loading %s into staging for date %s", csv_path, trade_date)

    # Read CSV
    df = pd.read_csv(csv_path, dtype=str)
    if df.empty:
        logger.warning("Empty CSV: %s", csv_path)
        return 0

    df = _clean_dataframe(df, trade_date)
    rows = len(df)

    conn = _get_connection()
    try:
        with conn.cursor() as cur:
            # Step 1: Delete existing data for this date (idempotent)
            cur.execute(
                "DELETE FROM stg_bhavcopy WHERE trading_date = %s",
                (trade_date,),
            )
            deleted = cur.rowcount
            if deleted:
                logger.info("Deleted %d existing staging rows for %s.", deleted, trade_date)

            # Step 2: Bulk insert
            cols = [c for c in STG_COLUMNS if c in df.columns]
            insert_sql = f"""
                INSERT INTO stg_bhavcopy ({', '.join(cols)})
                VALUES %s
            """
            values = [tuple(row[c] if pd.notna(row[c]) else None for c in cols)
                      for _, row in df.iterrows()]

            execute_values(cur, insert_sql, values, page_size=1000)

        conn.commit()
        logger.info("Inserted %d rows into stg_bhavcopy for %s.", rows, trade_date)
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

    return rows


# ─── Airflow-callable wrapper ────────────────────────────────────────────────
def load_staging_task(**context):
    """
    Airflow PythonOperator callable.

    Pulls the CSV file path from the download task's XCom,
    then loads it into the staging table.
    """
    ti = context["ti"]
    csv_path = ti.xcom_pull(task_ids="download_bhavcopy", key="csv_file_path")
    trade_date_str = ti.xcom_pull(task_ids="download_bhavcopy", key="trade_date")

    if not csv_path:
        logger.info("No CSV file to load (holiday/weekend). Skipping staging load.")
        ti.xcom_push(key="rows_loaded", value=0)
        return 0

    trade_date = datetime.strptime(trade_date_str, "%Y-%m-%d").date()
    rows = load_csv_to_staging(csv_path, trade_date)
    ti.xcom_push(key="rows_loaded", value=rows)
    return rows
