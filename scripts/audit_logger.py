"""
ETL Audit Logger
================
Tracks every pipeline run in the etl_audit_log table.

Key design decisions:
  - Every run is logged with status, row counts, errors, and duration.
  - The audit table drives incremental logic — downstream tasks query it
    to find the last successfully processed date.
  - Provides both Python helpers and an Airflow-callable wrapper.

Interview talking points:
  - Audit table is the single source of truth for pipeline state.
  - Enables incremental loads without external state management.
  - Captures partial-failure scenarios (RUNNING ➔ FAILED).
"""

import logging
import os
import time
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


def log_start(job_name: str, execution_date: date) -> int:
    """
    Log the start of a pipeline run.

    Returns:
        The audit log ID (used to update the same row on completion).
    """
    conn = _get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO etl_audit_log (job_name, execution_date, status, run_timestamp)
                VALUES (%s, %s, 'RUNNING', NOW())
                RETURNING id
                """,
                (job_name, execution_date),
            )
            audit_id = cur.fetchone()[0]
        conn.commit()
        logger.info("Audit log started: id=%d, job=%s, date=%s", audit_id, job_name, execution_date)
        return audit_id
    finally:
        conn.close()


def log_success(
    audit_id: int,
    rows_processed: int,
    execution_date: date,
    duration_seconds: float,
):
    """Update audit record to SUCCESS."""
    conn = _get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE etl_audit_log
                SET status                   = 'SUCCESS',
                    rows_processed           = %s,
                    last_successful_run_date = %s,
                    duration_seconds         = %s
                WHERE id = %s
                """,
                (rows_processed, execution_date, round(duration_seconds, 2), audit_id),
            )
        conn.commit()
        logger.info("Audit log SUCCESS: id=%d, rows=%d", audit_id, rows_processed)
    finally:
        conn.close()


def log_failure(audit_id: int, error_message: str, duration_seconds: float):
    """Update audit record to FAILED."""
    conn = _get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE etl_audit_log
                SET status           = 'FAILED',
                    error_message    = %s,
                    duration_seconds = %s
                WHERE id = %s
                """,
                (error_message[:2000], round(duration_seconds, 2), audit_id),
            )
        conn.commit()
        logger.warning("Audit log FAILED: id=%d, error=%s", audit_id, error_message[:200])
    finally:
        conn.close()


def get_last_successful_date(job_name: str) -> date | None:
    """
    Query the audit table for the most recent successfully processed date.
    This drives incremental/delta loading.

    Returns:
        The last successful date, or None if no successful runs exist.
    """
    conn = _get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT MAX(execution_date)
                FROM etl_audit_log
                WHERE job_name = %s
                  AND status = 'SUCCESS'
                """,
                (job_name,),
            )
            row = cur.fetchone()
            return row[0] if row and row[0] else None
    finally:
        conn.close()


# ─── Airflow-callable wrapper ────────────────────────────────────────────────
def update_audit_task(**context):
    """
    Airflow PythonOperator callable.

    Logs a SUCCESS entry in the audit table after all upstream tasks complete.
    If an upstream task failed, Airflow's dependency rules prevent this from running,
    so we only log SUCCESS here.
    """
    ti = context["ti"]
    execution_date_str = context["ds"]
    execution_date = datetime.strptime(execution_date_str, "%Y-%m-%d").date()

    rows_loaded = ti.xcom_pull(task_ids="load_to_staging", key="rows_loaded") or 0
    rows_transformed = ti.xcom_pull(task_ids="transform_to_fact", key="rows_transformed") or 0

    conn = _get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO etl_audit_log (
                    job_name, execution_date, status,
                    rows_processed, last_successful_run_date,
                    run_timestamp
                )
                VALUES (
                    'bse_bhavcopy_pipeline', %s, 'SUCCESS',
                    %s, %s, NOW()
                )
                """,
                (execution_date, rows_loaded + rows_transformed, execution_date),
            )
        conn.commit()
        logger.info(
            "Audit log updated: date=%s, rows=%d",
            execution_date, rows_loaded + rows_transformed,
        )
    finally:
        conn.close()
