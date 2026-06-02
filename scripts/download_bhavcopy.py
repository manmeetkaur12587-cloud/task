"""
BSE Bhavcopy Downloader
========================
Downloads daily Bhavcopy CSV files from BSE India website.

Key design decisions:
  - Tries multiple URL formats (CSV direct, ZIP archive) for resilience.
  - Gracefully handles weekends, holidays, and missing files (HTTP 404).
  - Saves raw CSV to the staging area for downstream processing.
  - Returns the file path or None (for Airflow XCom).

Interview talking points:
  - Idempotent: re-downloading the same date simply overwrites the file.
  - Uses requests.Session for connection pooling across retries.
  - Configurable via pipeline_config — no hardcoded URLs or paths.
"""

import io
import logging
import os
import zipfile
from datetime import date, datetime, timedelta
from pathlib import Path

import pandas as pd
import requests

import sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.pipeline_config import (
    BSE_BHAVCOPY_URL_TEMPLATE,
    BSE_BHAVCOPY_ZIP_URL_TEMPLATE,
    RAW_DATA_DIR,
    REQUEST_HEADERS,
    REQUEST_TIMEOUT,
)

logger = logging.getLogger(__name__)


def _is_trading_day(d: date) -> bool:
    """Quick check: weekdays only (holidays handled via HTTP response)."""
    return d.weekday() < 5  # Mon=0 … Fri=4


def _format_date_for_url(d: date, fmt: str = "ddmmyy") -> str:
    """
    BSE uses DDMMYY in filenames.
    Example: 2024-06-02 ➔ '020624'
    """
    return d.strftime("%d%m%y")


def download_bhavcopy_for_date(
    trade_date: date,
    output_dir: str | None = None,
) -> str | None:
    """
    Download the Bhavcopy CSV for a single trading date.

    Returns:
        Path to the saved CSV file, or None if data is unavailable.
    """
    if not _is_trading_day(trade_date):
        logger.info("Skipping %s — weekend (not a trading day).", trade_date)
        return None

    output_dir = output_dir or RAW_DATA_DIR
    Path(output_dir).mkdir(parents=True, exist_ok=True)

    date_str = _format_date_for_url(trade_date)
    output_file = os.path.join(output_dir, f"bhavcopy_{trade_date.isoformat()}.csv")

    session = requests.Session()
    session.headers.update(REQUEST_HEADERS)

    # Strategy 1: Direct CSV download
    csv_url = BSE_BHAVCOPY_URL_TEMPLATE.format(date=date_str)
    logger.info("Attempting CSV download: %s", csv_url)

    try:
        resp = session.get(csv_url, timeout=REQUEST_TIMEOUT)
        if resp.status_code == 200 and len(resp.content) > 100:
            # Validate it's actually CSV content
            content = resp.text.strip()
            if "SC_CODE" in content.upper() or "ISIN" in content.upper():
                with open(output_file, "w", encoding="utf-8") as f:
                    f.write(content)
                logger.info("Downloaded CSV for %s ➔ %s", trade_date, output_file)
                return output_file

        logger.info("CSV not available (status=%s). Trying ZIP…", resp.status_code)
    except requests.RequestException as e:
        logger.warning("CSV download failed: %s. Trying ZIP…", e)

    # Strategy 2: ZIP archive download
    zip_url = BSE_BHAVCOPY_ZIP_URL_TEMPLATE.format(date=date_str)
    logger.info("Attempting ZIP download: %s", zip_url)

    try:
        resp = session.get(zip_url, timeout=REQUEST_TIMEOUT)
        if resp.status_code == 200 and len(resp.content) > 100:
            with zipfile.ZipFile(io.BytesIO(resp.content)) as zf:
                csv_names = [n for n in zf.namelist() if n.lower().endswith(".csv")]
                if csv_names:
                    csv_content = zf.read(csv_names[0]).decode("utf-8", errors="replace")
                    with open(output_file, "w", encoding="utf-8") as f:
                        f.write(csv_content)
                    logger.info("Extracted ZIP for %s ➔ %s", trade_date, output_file)
                    return output_file

        logger.info(
            "ZIP not available (status=%s) for %s — likely a holiday.",
            resp.status_code,
            trade_date,
        )
    except (requests.RequestException, zipfile.BadZipFile) as e:
        logger.warning("ZIP download failed for %s: %s", trade_date, e)

    logger.info("No Bhavcopy data for %s (holiday / data not published).", trade_date)
    return None


def download_bhavcopy_range(
    start_date: date,
    end_date: date,
    output_dir: str | None = None,
) -> list[str]:
    """
    Download Bhavcopy files for a date range.
    Skips weekends and holidays automatically.

    Returns:
        List of successfully downloaded file paths.
    """
    downloaded = []
    current = start_date

    while current <= end_date:
        result = download_bhavcopy_for_date(current, output_dir)
        if result:
            downloaded.append(result)
        current += timedelta(days=1)

    logger.info(
        "Downloaded %d files for range %s to %s.",
        len(downloaded),
        start_date,
        end_date,
    )
    return downloaded


# ─── Airflow-callable wrapper ────────────────────────────────────────────────
def download_task(**context):
    """
    Airflow PythonOperator callable.

    Reads `execution_date` from the Airflow context to determine which
    date's Bhavcopy to download. Pushes the file path via XCom.
    """
    execution_date = context["ds"]  # 'YYYY-MM-DD' string
    trade_date = datetime.strptime(execution_date, "%Y-%m-%d").date()

    logger.info("download_task triggered for trade_date=%s", trade_date)
    file_path = download_bhavcopy_for_date(trade_date)

    # Push to XCom so downstream tasks know where the file is
    context["ti"].xcom_push(key="csv_file_path", value=file_path)
    context["ti"].xcom_push(key="trade_date", value=trade_date.isoformat())

    return file_path
