"""
Central configuration for the BSE Bhavcopy Pipeline.
All tuneable parameters live here — nothing is hardcoded in DAGs or scripts.
"""

import os
from datetime import timedelta

# ─── Database ────────────────────────────────────────────────────────────────
DB_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", "postgres"),
    "port": int(os.getenv("POSTGRES_PORT", 5432)),
    "database": os.getenv("POSTGRES_DB", "bse_bhavcopy"),
    "user": os.getenv("POSTGRES_USER", "airflow"),
    "password": os.getenv("POSTGRES_PASSWORD", "airflow"),
}

SQLALCHEMY_CONN = (
    f"postgresql+psycopg2://{DB_CONFIG['user']}:{DB_CONFIG['password']}"
    f"@{DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['database']}"
)

# ─── BSE Bhavcopy URLs ──────────────────────────────────────────────────────
# BSE publishes daily Bhavcopy as CSV files. The filename format uses DDMMYY.
# Example: EQ_ISINCODE_020624.CSV for 2024-06-02
BSE_BHAVCOPY_URL_TEMPLATE = (
    "https://www.bseindia.com/download/BhavCopy/Equity/EQ_ISINCODE_{date}.CSV"
)

# Alternative compressed format
BSE_BHAVCOPY_ZIP_URL_TEMPLATE = (
    "https://www.bseindia.com/download/BhavCopy/Equity/eq{date}_csv.zip"
)

# ─── File paths ──────────────────────────────────────────────────────────────
RAW_DATA_DIR = os.getenv("RAW_DATA_DIR", "/opt/airflow/data/raw")
PROCESSED_DATA_DIR = os.getenv("PROCESSED_DATA_DIR", "/opt/airflow/data/processed")

# ─── Column mappings ────────────────────────────────────────────────────────
# Maps raw CSV column names (BSE format) ➔ staging table columns
BSE_COLUMN_MAP = {
    "SC_CODE": "sc_code",
    "SC_NAME": "sc_name",
    "SC_GROUP": "sc_group",
    "SC_TYPE": "sc_type",
    "OPEN": "open_price",
    "HIGH": "high_price",
    "LOW": "low_price",
    "CLOSE": "close_price",
    "LAST": "last_price",
    "PREVCLOSE": "prev_close",
    "NO_TRADES": "no_trades",
    "NO_OF_SHRS": "no_of_shrs",
    "NET_TURNOV": "net_turnov",
    "TDCLOINDI": "tdcloindi",
    "ISIN_CODE": "isin_code",
}

# ─── DAG defaults ────────────────────────────────────────────────────────────
DAG_DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
}

# ─── Backfill ────────────────────────────────────────────────────────────────
BACKFILL_DAYS = 365  # 1 year of historical data
REQUEST_TIMEOUT = 30  # seconds
REQUEST_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/120.0.0.0 Safari/537.36"
    ),
    "Accept": "text/csv,text/html,application/xhtml+xml",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": "https://www.bseindia.com/markets/MarketInfo/BhavCopy.aspx",
}
