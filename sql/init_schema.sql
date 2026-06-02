-- ============================================================================
-- BSE Bhavcopy Pipeline — Database Schema
-- ============================================================================
-- This script initialises the PostgreSQL schema for the BSE Bhavcopy ETL
-- pipeline. It is automatically executed when the Postgres container starts
-- for the first time (via docker-entrypoint-initdb.d).
--
-- Tables:
--   1. stg_bhavcopy        – raw ingested CSV data (staging)
--   2. fact_stock_prices    – cleaned, transformed, analytics-ready table
--   3. etl_audit_log        – pipeline execution tracking
-- ============================================================================

-- ─── 1. Staging Table ───────────────────────────────────────────────────────
-- Holds the raw CSV rows exactly as downloaded from BSE.
-- Truncated and reloaded for each date to guarantee idempotency.

CREATE TABLE IF NOT EXISTS stg_bhavcopy (
    id              BIGSERIAL PRIMARY KEY,
    sc_code         VARCHAR(20),
    sc_name         VARCHAR(200),
    sc_group        VARCHAR(10),
    sc_type         VARCHAR(10),
    open_price      NUMERIC(18, 4),
    high_price      NUMERIC(18, 4),
    low_price       NUMERIC(18, 4),
    close_price     NUMERIC(18, 4),
    last_price      NUMERIC(18, 4),
    prev_close      NUMERIC(18, 4),
    no_trades       BIGINT,
    no_of_shrs      BIGINT,
    net_turnov      NUMERIC(22, 4),
    tdcloindi       VARCHAR(20),
    isin_code       VARCHAR(20),
    trading_date    DATE,
    load_timestamp  TIMESTAMP DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_stg_bhavcopy_trading_date
    ON stg_bhavcopy (trading_date);

CREATE INDEX IF NOT EXISTS idx_stg_bhavcopy_isin
    ON stg_bhavcopy (isin_code);


-- ─── 2. Fact Table ──────────────────────────────────────────────────────────
-- Cleaned, de-duplicated data with a rolling average derived column.
-- Partitioned by trade_date (monthly range partitioning) for query performance.

CREATE TABLE IF NOT EXISTS fact_stock_prices (
    id                      BIGSERIAL,
    symbol                  VARCHAR(20)  NOT NULL,   -- sc_code from BSE
    sc_name                 VARCHAR(200),
    isin_code               VARCHAR(20),
    trade_date              DATE         NOT NULL,
    open_price              NUMERIC(18, 4),
    high_price              NUMERIC(18, 4),
    low_price               NUMERIC(18, 4),
    close_price             NUMERIC(18, 4),
    last_price              NUMERIC(18, 4),
    prev_close              NUMERIC(18, 4),
    volume                  BIGINT,
    net_turnover            NUMERIC(22, 4),
    no_trades               BIGINT,
    avg_close_last_3_days   NUMERIC(18, 4),  -- rolling avg of prev 3 trading days
    created_at              TIMESTAMP DEFAULT NOW(),
    updated_at              TIMESTAMP DEFAULT NOW(),
    PRIMARY KEY (id, trade_date)
) PARTITION BY RANGE (trade_date);

-- Helper function to create monthly partitions dynamically
CREATE OR REPLACE FUNCTION create_monthly_partition(table_name TEXT, start_date DATE)
RETURNS VOID AS $$
DECLARE
    partition_name TEXT;
    end_date DATE;
BEGIN
    partition_name := table_name || '_' || TO_CHAR(start_date, 'YYYY_MM');
    end_date := start_date + INTERVAL '1 month';

    EXECUTE format(
        'CREATE TABLE IF NOT EXISTS %I PARTITION OF %I
         FOR VALUES FROM (%L) TO (%L)',
        partition_name, table_name, start_date, end_date
    );
END;
$$ LANGUAGE plpgsql;

-- Pre-create partitions for the last ~14 months + 2 months ahead
DO $$
DECLARE
    m DATE;
BEGIN
    FOR m IN
        SELECT generate_series(
            DATE_TRUNC('month', CURRENT_DATE - INTERVAL '14 months'),
            DATE_TRUNC('month', CURRENT_DATE + INTERVAL '2 months'),
            '1 month'::INTERVAL
        )
    LOOP
        PERFORM create_monthly_partition('fact_stock_prices', m);
    END LOOP;
END $$;

-- Indexes for the fact table (created on the parent; inherited by partitions)
CREATE INDEX IF NOT EXISTS idx_fact_symbol_date
    ON fact_stock_prices (symbol, trade_date);

CREATE INDEX IF NOT EXISTS idx_fact_trade_date
    ON fact_stock_prices (trade_date);

CREATE INDEX IF NOT EXISTS idx_fact_isin
    ON fact_stock_prices (isin_code);

-- Unique constraint to prevent duplicate inserts (idempotency)
CREATE UNIQUE INDEX IF NOT EXISTS uq_fact_symbol_trade_date
    ON fact_stock_prices (symbol, trade_date);


-- ─── 3. Audit Log Table ────────────────────────────────────────────────────
-- Tracks every pipeline execution for observability and incremental-load logic.

CREATE TABLE IF NOT EXISTS etl_audit_log (
    id                          BIGSERIAL PRIMARY KEY,
    job_name                    VARCHAR(100)  NOT NULL,
    execution_date              DATE,
    last_successful_run_date    DATE,
    rows_processed              INTEGER       DEFAULT 0,
    status                      VARCHAR(20)   NOT NULL
                                    CHECK (status IN ('RUNNING', 'SUCCESS', 'FAILED')),
    error_message               TEXT,
    run_timestamp               TIMESTAMP     DEFAULT NOW(),
    duration_seconds            NUMERIC(10, 2)
);

CREATE INDEX IF NOT EXISTS idx_audit_job_status
    ON etl_audit_log (job_name, status);

CREATE INDEX IF NOT EXISTS idx_audit_exec_date
    ON etl_audit_log (execution_date);
