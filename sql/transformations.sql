-- ============================================================================
-- BSE Bhavcopy Pipeline — SQL Transformations
-- ============================================================================
-- These queries can be run standalone against the PostgreSQL database.
-- They demonstrate the SQL skills tested in the interview.
-- ============================================================================


-- ─── 1. STAGING ➔ FACT UPSERT ──────────────────────────────────────────────
-- Moves cleaned data from stg_bhavcopy to fact_stock_prices.
-- ON CONFLICT ensures idempotency — re-running won't create duplicates.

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
WHERE trading_date = :target_date              -- parameterised, not hardcoded!
  AND sc_code IS NOT NULL                      -- filter bad records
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
    updated_at    = NOW();


-- ─── 2. ROLLING AVERAGE — avg_close_last_3_days ────────────────────────────
-- Computes the average close price of the PREVIOUS 3 trading days.
-- Uses ROWS BETWEEN 3 PRECEDING AND 1 PRECEDING to exclude the current row.
-- Handles missing dates (weekends/holidays) naturally because we only have
-- rows for actual trading days — the window operates on rows, not calendar days.

WITH rolling AS (
    SELECT
        id,
        trade_date,
        symbol,
        close_price,
        AVG(close_price) OVER (
            PARTITION BY symbol
            ORDER BY trade_date
            ROWS BETWEEN 3 PRECEDING AND 1 PRECEDING
        ) AS avg_close_3d,
        -- For debugging: shows how many previous rows are in the window
        COUNT(*) OVER (
            PARTITION BY symbol
            ORDER BY trade_date
            ROWS BETWEEN 3 PRECEDING AND 1 PRECEDING
        ) AS prev_rows_count
    FROM fact_stock_prices
)
UPDATE fact_stock_prices f
SET avg_close_last_3_days = r.avg_close_3d
FROM rolling r
WHERE f.id = r.id
  AND f.trade_date = r.trade_date;


-- ─── 3. INCREMENTAL LOAD — Find last processed date from audit table ───────
-- The audit table drives incremental ETL: we only process dates AFTER
-- the last successfully processed date.

SELECT COALESCE(
    MAX(execution_date),
    CURRENT_DATE - INTERVAL '365 days'  -- fallback: 1 year ago
) AS resume_from_date
FROM etl_audit_log
WHERE job_name = 'bse_bhavcopy_pipeline'
  AND status = 'SUCCESS';


-- ─── 4. BONUS: Top 5 stocks with highest 10-day volatility (last 3 months) ─
-- Volatility = STDDEV of daily percentage returns over a rolling 10-day window.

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
    WHERE trade_date >= CURRENT_DATE - INTERVAL '3 months'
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
    WHERE window_size >= 10   -- full 10-day windows only
    ORDER BY symbol, trade_date DESC
)
SELECT
    symbol,
    sc_name,
    trade_date    AS latest_date,
    close_price   AS latest_close,
    ROUND(volatility_10d::numeric, 4) AS volatility_10d_pct
FROM latest_vol
WHERE volatility_10d IS NOT NULL
ORDER BY volatility_10d DESC
LIMIT 5;


-- ─── 5. DATA VALIDATION QUERIES ────────────────────────────────────────────

-- 5a. Check for NULLs in critical columns
SELECT
    trading_date,
    SUM(CASE WHEN sc_code IS NULL THEN 1 ELSE 0 END)     AS null_sc_code,
    SUM(CASE WHEN close_price IS NULL THEN 1 ELSE 0 END) AS null_close_price,
    COUNT(*)                                               AS total_rows
FROM stg_bhavcopy
GROUP BY trading_date
ORDER BY trading_date DESC
LIMIT 10;

-- 5b. Detect duplicates in staging
SELECT sc_code, trading_date, COUNT(*) AS cnt
FROM stg_bhavcopy
GROUP BY sc_code, trading_date
HAVING COUNT(*) > 1;

-- 5c. Price sanity: high < low (should be zero)
SELECT symbol, trade_date, high_price, low_price
FROM fact_stock_prices
WHERE high_price < low_price;

-- 5d. Row count reconciliation
SELECT
    s.trading_date,
    s.stg_count,
    f.fact_count,
    s.stg_count - COALESCE(f.fact_count, 0) AS difference
FROM (
    SELECT trading_date, COUNT(*) AS stg_count
    FROM stg_bhavcopy
    GROUP BY trading_date
) s
LEFT JOIN (
    SELECT trade_date, COUNT(*) AS fact_count
    FROM fact_stock_prices
    GROUP BY trade_date
) f ON s.trading_date = f.trade_date
ORDER BY s.trading_date DESC;


-- ─── 6. DAILY MARKET SUMMARY ───────────────────────────────────────────────

SELECT
    trade_date,
    COUNT(*)                                                AS total_stocks,
    SUM(volume)                                             AS total_volume,
    ROUND(SUM(net_turnover)::numeric, 2)                    AS total_turnover_cr,
    ROUND(AVG(close_price)::numeric, 2)                     AS avg_close_price,
    COUNT(*) FILTER (WHERE close_price > prev_close)        AS gainers,
    COUNT(*) FILTER (WHERE close_price < prev_close)        AS losers,
    COUNT(*) FILTER (WHERE close_price = prev_close)        AS unchanged
FROM fact_stock_prices
WHERE trade_date >= CURRENT_DATE - INTERVAL '30 days'
GROUP BY trade_date
ORDER BY trade_date DESC;
