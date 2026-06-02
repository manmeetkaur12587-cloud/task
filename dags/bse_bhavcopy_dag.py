"""
BSE Bhavcopy ETL Pipeline — Airflow DAG
========================================

A production-grade DAG that:
  1. Downloads BSE Bhavcopy CSV for the execution date
  2. Loads raw data into a staging table
  3. Validates data quality
  4. Transforms and loads into fact_stock_prices (with rolling avg)
  5. Updates the audit log

Design highlights:
  - Parameterised: uses Airflow's execution_date for date-based runs.
  - Backfill-friendly: can be run with `airflow dags backfill` for historical data.
  - Idempotent: re-running any date produces the same result.
  - Retry-enabled: 3 retries with exponential backoff.
  - Modular: each step is an independent Python callable.

DAG Graph:
  download_bhavcopy ➔ load_to_staging ➔ validate_data ➔ transform_to_fact ➔ update_audit_log
"""

import os
import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator, ShortCircuitOperator

# Add project root to path so scripts can import config
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config.pipeline_config import DAG_DEFAULT_ARGS
from scripts.download_bhavcopy import download_task
from scripts.load_staging import load_staging_task
from scripts.transform_to_fact import transform_task
from scripts.audit_logger import update_audit_task
from scripts.data_validation import validate_data_task


# ─── DAG Definition ──────────────────────────────────────────────────────────

with DAG(
    dag_id="bse_bhavcopy_pipeline",
    default_args=DAG_DEFAULT_ARGS,
    description="ETL pipeline: BSE Bhavcopy ➔ PostgreSQL (staging ➔ fact table)",
    # Schedule: Run at 6:30 PM IST (1:00 PM UTC) on weekdays (Mon–Fri).
    # BSE publishes Bhavcopy after market close (~3:30 PM IST).
    schedule_interval="0 13 * * 1-5",
    start_date=datetime(2024, 6, 1),
    catchup=True,       # Enables backfill for historical data
    max_active_runs=3,   # Limit parallel backfill runs
    tags=["bse", "bhavcopy", "etl", "equity"],
    doc_md=__doc__,
) as dag:

    # ── Task 1: Download Bhavcopy CSV ────────────────────────────────────
    download_bhavcopy = PythonOperator(
        task_id="download_bhavcopy",
        python_callable=download_task,
        provide_context=True,
        doc_md="""
        Downloads the Bhavcopy CSV for the execution date from BSE India.
        Tries both direct CSV and ZIP formats.
        Pushes the file path to XCom for downstream tasks.
        Gracefully handles weekends/holidays (returns None).
        """,
    )

    # ── Task 2: Load into Staging ────────────────────────────────────────
    load_to_staging = PythonOperator(
        task_id="load_to_staging",
        python_callable=load_staging_task,
        provide_context=True,
        doc_md="""
        Loads the raw CSV into stg_bhavcopy.
        DELETE + INSERT for the date → idempotent.
        Skips if no file was downloaded (holiday).
        """,
    )

    # ── Task 3: Validate Data Quality ────────────────────────────────────
    validate_data = PythonOperator(
        task_id="validate_data",
        python_callable=validate_data_task,
        provide_context=True,
        doc_md="""
        Runs data quality checks:
        - NULL checks on critical columns
        - Duplicate detection
        - Price sanity (no negatives, high >= low)
        - Row count reconciliation
        Fails the task if critical issues are found.
        """,
    )

    # ── Task 4: Transform & Load into Fact Table ─────────────────────────
    transform_to_fact = PythonOperator(
        task_id="transform_to_fact",
        python_callable=transform_task,
        provide_context=True,
        doc_md="""
        Transforms staging ➔ fact_stock_prices:
        - Cleans data, renames columns
        - UPSERT (INSERT ON CONFLICT) for idempotency
        - Computes avg_close_last_3_days via SQL window function
        - Auto-creates monthly partitions as needed
        """,
    )

    # ── Task 5: Update Audit Log ─────────────────────────────────────────
    update_audit_log = PythonOperator(
        task_id="update_audit_log",
        python_callable=update_audit_task,
        provide_context=True,
        trigger_rule="all_success",  # Only log SUCCESS when everything passes
        doc_md="""
        Logs a SUCCESS entry in etl_audit_log.
        Records rows processed, execution date, and timestamp.
        Only runs if all upstream tasks succeed.
        """,
    )

    # ── Task Dependencies ────────────────────────────────────────────────
    # Linear pipeline with validation gate before transformation
    download_bhavcopy >> load_to_staging >> validate_data >> transform_to_fact >> update_audit_log
