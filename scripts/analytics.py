"""
Analytical Queries (Bonus)
==========================
Provides SQL-based analytics on the fact_stock_prices table.

Included queries:
  1. Top 5 stocks with highest 10-day volatility in last 3 months
  2. Rolling average validation
  3. Daily market summary

Interview talking points:
  - All analytics use SQL — no Python loops for aggregation.
  - Window functions (STDDEV, AVG) over custom frames.
  - Volatility = standard deviation of daily returns.
"""

import logging
import os
from datetime import date, timedelta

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


def top_5_volatile_stocks(as_of_date: date | None = None) -> list[dict]:
    """
    Find top 5 stocks with highest 10-day volatility in the last 3 months.

    Volatility = STDDEV of daily percentage returns over a 10-day rolling window.

    SQL Approach:
      1. Compute daily return: (close - prev_close) / prev_close
      2. Compute 10-day rolling STDDEV of returns per symbol.
      3. Rank by the most recent 10-day volatility, pick top 5.
    """
    as_of_date = as_of_date or date.today()
    three_months_ago = as_of_date - timedelta(days=90)

    query = """
        WITH daily_returns AS (
            SELECT
                symbol,
                sc_name,
                trade_date,
                close_price,
                prev_close,
                CASE
                    WHEN prev_close > 0
                    THEN (close_price - prev_close) / prev_close * 100
                    ELSE NULL
                END AS daily_return_pct
            FROM fact_stock_prices
            WHERE trade_date BETWEEN %(start_date)s AND %(end_date)s
              AND close_price IS NOT NULL
              AND prev_close IS NOT NULL
              AND prev_close > 0
        ),
        rolling_vol AS (
            SELECT
                symbol,
                sc_name,
                trade_date,
                close_price,
                daily_return_pct,
                STDDEV(daily_return_pct) OVER (
                    PARTITION BY symbol
                    ORDER BY trade_date
                    ROWS BETWEEN 9 PRECEDING AND CURRENT ROW
                ) AS volatility_10d,
                COUNT(*) OVER (
                    PARTITION BY symbol
                    ORDER BY trade_date
                    ROWS BETWEEN 9 PRECEDING AND CURRENT ROW
                ) AS window_size
            FROM daily_returns
        ),
        latest_vol AS (
            SELECT DISTINCT ON (symbol)
                symbol,
                sc_name,
                trade_date,
                close_price,
                volatility_10d,
                window_size
            FROM rolling_vol
            WHERE window_size >= 10   -- only consider full windows
            ORDER BY symbol, trade_date DESC
        )
        SELECT
            symbol,
            sc_name,
            trade_date    AS latest_date,
            close_price   AS latest_close,
            ROUND(volatility_10d::numeric, 4) AS volatility_10d
        FROM latest_vol
        WHERE volatility_10d IS NOT NULL
        ORDER BY volatility_10d DESC
        LIMIT 5
    """

    conn = _get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(query, {"start_date": three_months_ago, "end_date": as_of_date})
            columns = [desc[0] for desc in cur.description]
            results = [dict(zip(columns, row)) for row in cur.fetchall()]
    finally:
        conn.close()

    for r in results:
        logger.info(
            "Volatile stock: %s (%s) — volatility_10d=%.4f",
            r["symbol"], r["sc_name"], r["volatility_10d"],
        )

    return results


def daily_market_summary(trade_date: date) -> dict:
    """Summary stats for a single trading day."""
    conn = _get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    COUNT(*)                              AS total_stocks,
                    SUM(volume)                           AS total_volume,
                    SUM(net_turnover)                     AS total_turnover,
                    ROUND(AVG(close_price)::numeric, 2)   AS avg_close,
                    COUNT(*) FILTER (WHERE close_price > prev_close) AS gainers,
                    COUNT(*) FILTER (WHERE close_price < prev_close) AS losers,
                    COUNT(*) FILTER (WHERE close_price = prev_close) AS unchanged
                FROM fact_stock_prices
                WHERE trade_date = %s
                """,
                (trade_date,),
            )
            row = cur.fetchone()
            cols = [d[0] for d in cur.description]
            return dict(zip(cols, row))
    finally:
        conn.close()
