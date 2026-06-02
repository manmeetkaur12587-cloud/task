"""
Data Validation Checks
======================
Validates data quality after each pipeline stage.

Checks performed:
  - Null checks on critical columns
  - Duplicate detection
  - Price sanity checks (negative prices, open > high, etc.)
  - Row-count reconciliation between staging and fact

Interview talking points:
  - Data quality gates prevent bad data from reaching the fact table.
  - Raises exceptions on critical failures so Airflow marks the task as FAILED.
  - Logging-only for warnings (non-critical issues).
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


def check_nulls(trade_date: date) -> dict:
    """Check for NULL values in critical columns of staging data."""
    conn = _get_connection()
    results = {}
    try:
        with conn.cursor() as cur:
            critical_cols = ["sc_code", "close_price", "trading_date"]
            for col in critical_cols:
                cur.execute(
                    f"SELECT COUNT(*) FROM stg_bhavcopy "
                    f"WHERE trading_date = %s AND {col} IS NULL",
                    (trade_date,),
                )
                null_count = cur.fetchone()[0]
                results[col] = null_count
                if null_count > 0:
                    logger.warning(
                        "NULL check: %d rows with NULL %s on %s",
                        null_count, col, trade_date,
                    )
    finally:
        conn.close()

    return results


def check_duplicates_staging(trade_date: date) -> int:
    """Detect duplicate rows in staging (same sc_code + trading_date)."""
    conn = _get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT COUNT(*) FROM (
                    SELECT sc_code, trading_date, COUNT(*)
                    FROM stg_bhavcopy
                    WHERE trading_date = %s
                    GROUP BY sc_code, trading_date
                    HAVING COUNT(*) > 1
                ) dupes
                """,
                (trade_date,),
            )
            dup_count = cur.fetchone()[0]
            if dup_count > 0:
                logger.warning(
                    "Duplicate check: %d duplicate sc_code entries on %s",
                    dup_count, trade_date,
                )
            return dup_count
    finally:
        conn.close()


def check_price_sanity(trade_date: date) -> dict:
    """Validate price logic (e.g., high >= low, no negative prices)."""
    conn = _get_connection()
    results = {}
    try:
        with conn.cursor() as cur:
            # Negative prices
            cur.execute(
                """
                SELECT COUNT(*) FROM stg_bhavcopy
                WHERE trading_date = %s
                  AND (open_price < 0 OR high_price < 0
                       OR low_price < 0 OR close_price < 0)
                """,
                (trade_date,),
            )
            results["negative_prices"] = cur.fetchone()[0]

            # High < Low
            cur.execute(
                """
                SELECT COUNT(*) FROM stg_bhavcopy
                WHERE trading_date = %s
                  AND high_price < low_price
                """,
                (trade_date,),
            )
            results["high_lt_low"] = cur.fetchone()[0]

            # Zero volume
            cur.execute(
                """
                SELECT COUNT(*) FROM stg_bhavcopy
                WHERE trading_date = %s
                  AND no_of_shrs = 0
                """,
                (trade_date,),
            )
            results["zero_volume"] = cur.fetchone()[0]

        for check_name, count in results.items():
            if count > 0:
                logger.warning(
                    "Price sanity — %s: %d rows on %s",
                    check_name, count, trade_date,
                )
    finally:
        conn.close()

    return results


def check_row_counts(trade_date: date) -> dict:
    """Reconcile row counts between staging and fact tables."""
    conn = _get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT COUNT(*) FROM stg_bhavcopy WHERE trading_date = %s",
                (trade_date,),
            )
            stg_count = cur.fetchone()[0]

            cur.execute(
                "SELECT COUNT(*) FROM fact_stock_prices WHERE trade_date = %s",
                (trade_date,),
            )
            fact_count = cur.fetchone()[0]

        results = {
            "staging_rows": stg_count,
            "fact_rows": fact_count,
            "difference": stg_count - fact_count,
        }
        if results["difference"] != 0:
            logger.warning(
                "Row count mismatch for %s: staging=%d, fact=%d (diff=%d). "
                "Some rows may have been filtered (NULL sc_code/close_price).",
                trade_date, stg_count, fact_count, results["difference"],
            )
        return results
    finally:
        conn.close()


def run_all_validations(trade_date: date) -> dict:
    """Run all validation checks and return a summary."""
    summary = {
        "trade_date": trade_date.isoformat(),
        "null_checks": check_nulls(trade_date),
        "duplicate_count": check_duplicates_staging(trade_date),
        "price_sanity": check_price_sanity(trade_date),
        "row_counts": check_row_counts(trade_date),
    }

    # Determine overall pass/fail
    critical_nulls = sum(summary["null_checks"].values())
    has_critical_issues = (
        critical_nulls > 0
        and summary["null_checks"].get("trading_date", 0) > 0
    )

    summary["overall_status"] = "FAIL" if has_critical_issues else "PASS"
    logger.info("Validation summary for %s: %s", trade_date, summary["overall_status"])

    return summary


# ─── Airflow-callable wrapper ────────────────────────────────────────────────
def validate_data_task(**context):
    """
    Airflow PythonOperator callable.
    Runs all data validation checks after transformation.
    """
    ti = context["ti"]
    trade_date_str = ti.xcom_pull(task_ids="download_bhavcopy", key="trade_date")
    rows_loaded = ti.xcom_pull(task_ids="load_to_staging", key="rows_loaded") or 0

    if not rows_loaded:
        logger.info("No data to validate (holiday/weekend). Skipping.")
        return {"overall_status": "SKIPPED"}

    trade_date = datetime.strptime(trade_date_str, "%Y-%m-%d").date()
    results = run_all_validations(trade_date)

    ti.xcom_push(key="validation_results", value=results)

    if results["overall_status"] == "FAIL":
        raise ValueError(
            f"Data validation FAILED for {trade_date}: {results}"
        )

    return results
