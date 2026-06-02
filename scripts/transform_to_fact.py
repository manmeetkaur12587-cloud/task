"""
Fact Table Transformer
======================
Transforms staging data into the fact_stock_prices table.

Key design decisions:
  - SQL-first approach: all heavy lifting is done in PostgreSQL.
  - Uses INSERT … ON CONFLICT (upsert) for idempotency.
  - Computes avg_close_last_3_days via SQL window function (not Python).
  - Creates monthly partitions on-the-fly for new months.

Interview talking points:
  - ON CONFLICT DO UPDATE ➔ idempotent re-runs without duplicates.
  - Window function LAG() with ROWS BETWEEN ➔ rolling average.
  - Partition management ➔ automatic monthly partitions.
"""

import logging
import os
from datetime import date, datetime

import psycopg2

import sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.pipeline_config import DB_CONFIG

logger = logging.getLogger(__name__)


def _get_connection():
    return psycopg2.connect(
        host=DB_CONFIG["host"],
        port=DB_CONFIG["port"],
        dbname=DB_CONFIG["database"],
        user=DB_CONFIG["user"],
        password=DB_CONFIG["password"],
    )


def _ensure_partition_exists(conn, trade_date: date):
    """
    Dynamically create a monthly partition if it doesn't exist.
    This avoids INSERT failures for dates outside existing partitions.
    """
    with conn.cursor() as cur:
        cur.execute(
            "SELECT create_monthly_partition('fact_stock_prices', DATE_TRUNC('month', %s::date))",
            (trade_date,),
        )
    conn.commit()
    logger.info("Ensured partition exists for %s.", trade_date)


def transform_and_load(trade_date: date) -> int:
    """
    Transform staging data for `trade_date` into fact_stock_prices.

    Steps:
      1. Ensure the target monthly partition exists.
      2. INSERT from staging with ON CONFLICT DO UPDATE (upsert).
      3. Recompute avg_close_last_3_days for affected symbols.

    Returns:
        Number of rows upserted.
    """
    conn = _get_connection()

    try:
        # Step 1: Ensure partition
        _ensure_partition_exists(conn, trade_date)

        with conn.cursor() as cur:
            # Step 2: Upsert from staging ➔ fact
            # This query inserts cleaned data and handles duplicates gracefully.
            upsert_sql = """
                INSERT INTO fact_stock_prices (
                    symbol, sc_name, isin_code, trade_date,
                    open_price, high_price, low_price, close_price,
                    last_price, prev_close, volume, net_turnover,
                    no_trades, updated_at
                )
                SELECT
                    sc_code         AS symbol,
                    sc_name,
                    isin_code,
                    trading_date    AS trade_date,
                    open_price,
                    high_price,
                    low_price,
                    close_price,
                    last_price,
                    prev_close,
                    no_of_shrs      AS volume,
                    net_turnov       AS net_turnover,
                    no_trades,
                    NOW()            AS updated_at
                FROM stg_bhavcopy
                WHERE trading_date = %(trade_date)s
                  AND sc_code IS NOT NULL
                  AND close_price IS NOT NULL
                ON CONFLICT (symbol, trade_date)
                DO UPDATE SET
                    sc_name       = EXCLUDED.sc_name,
                    isin_code     = EXCLUDED.isin_code,
                    open_price    = EXCLUDED.open_price,
                    high_price    = EXCLUDED.high_price,
                    low_price     = EXCLUDED.low_price,
                    close_price   = EXCLUDED.close_price,
                    last_price    = EXCLUDED.last_price,
                    prev_close    = EXCLUDED.prev_close,
                    volume        = EXCLUDED.volume,
                    net_turnover  = EXCLUDED.net_turnover,
                    no_trades     = EXCLUDED.no_trades,
                    updated_at    = NOW()
            """
            cur.execute(upsert_sql, {"trade_date": trade_date})
            rows_affected = cur.rowcount
            logger.info("Upserted %d rows into fact_stock_prices for %s.", rows_affected, trade_date)

            # Step 3: Recompute avg_close_last_3_days
            # Uses a CTE with window function to calculate rolling average
            # of the PREVIOUS 3 trading days (excluding current day).
            update_avg_sql = """
                WITH rolling AS (
                    SELECT
                        id,
                        trade_date,
                        symbol,
                        AVG(close_price) OVER (
                            PARTITION BY symbol
                            ORDER BY trade_date
                            ROWS BETWEEN 3 PRECEDING AND 1 PRECEDING
                        ) AS avg_close_3d
                    FROM fact_stock_prices
                    WHERE symbol IN (
                        SELECT DISTINCT sc_code
                        FROM stg_bhavcopy
                        WHERE trading_date = %(trade_date)s
                    )
                )
                UPDATE fact_stock_prices f
                SET avg_close_last_3_days = r.avg_close_3d
                FROM rolling r
                WHERE f.id = r.id
                  AND f.trade_date = r.trade_date
            """
            cur.execute(update_avg_sql, {"trade_date": trade_date})
            logger.info("Updated avg_close_last_3_days for affected symbols.")

        conn.commit()
        return rows_affected

    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


# ─── Airflow-callable wrapper ────────────────────────────────────────────────
def transform_task(**context):
    """
    Airflow PythonOperator callable.

    Transforms staging data to fact table for the execution date.
    Skips if no data was loaded into staging (holiday/weekend).
    """
    ti = context["ti"]
    rows_loaded = ti.xcom_pull(task_ids="load_to_staging", key="rows_loaded")
    trade_date_str = ti.xcom_pull(task_ids="download_bhavcopy", key="trade_date")

    if not rows_loaded:
        logger.info("No staging data to transform. Skipping.")
        ti.xcom_push(key="rows_transformed", value=0)
        return 0

    trade_date = datetime.strptime(trade_date_str, "%Y-%m-%d").date()
    rows = transform_and_load(trade_date)
    ti.xcom_push(key="rows_transformed", value=rows)
    return rows
