# BSE Bhavcopy Pipeline — Interview Preparation Guide

This document explains **every design decision, SQL concept, and engineering pattern** used in this project. Read this thoroughly before your interview.

---

## Table of Contents

1. [High-Level Architecture](#1-high-level-architecture)
2. [Airflow DAG Design](#2-airflow-dag-design)
3. [Data Ingestion (Extract)](#3-data-ingestion-extract)
4. [Staging Table Design](#4-staging-table-design)
5. [Fact Table Design](#5-fact-table-design)
6. [SQL Window Functions — Rolling Average](#6-sql-window-functions--rolling-average)
7. [Incremental ETL & Idempotency](#7-incremental-etl--idempotency)
8. [Audit Logging](#8-audit-logging)
9. [Data Quality & Validation](#9-data-quality--validation)
10. [Indexing & Partitioning](#10-indexing--partitioning)
11. [Error Handling & Retries](#11-error-handling--retries)
12. [Bonus: Volatility Query](#12-bonus-volatility-query)
13. [Common Interview Questions & Answers](#13-common-interview-questions--answers)
14. [Mistakes to Avoid](#14-mistakes-to-avoid)

---

## 1. High-Level Architecture

### What is a Bhavcopy?
A **Bhavcopy** is a daily file published by BSE (Bombay Stock Exchange) that contains the end-of-day prices for all listed securities. It includes open, high, low, close prices, volume, and turnover for each stock.

### ETL Flow
```
Extract          Transform          Load
  │                 │                 │
  ▼                 ▼                 ▼
BSE CSV ──▶ stg_bhavcopy ──▶ fact_stock_prices
                                     │
                                     ▼
                              avg_close_last_3_days
                              (SQL window function)
```

### Why this architecture?
- **Staging layer** separates raw ingestion from business logic. If transformation fails, raw data is preserved.
- **Fact table** is the "golden" dataset — cleaned, de-duplicated, and enriched with derived columns.
- **Audit table** provides observability and drives incremental logic.

### Key Interview Answer:
> "I designed a three-layer architecture: raw staging for ingestion, a fact table for analytics-ready data, and an audit table for pipeline observability. This separation of concerns ensures that a failure at any stage doesn't corrupt the final dataset, and re-runs are safe because the pipeline is idempotent."

---

## 2. Airflow DAG Design

### DAG Structure
```python
download_bhavcopy >> load_to_staging >> validate_data >> transform_to_fact >> update_audit_log
```

### Why this task order?
1. **Download first** — no point processing if we can't get the file.
2. **Load to staging** — get raw data into the database ASAP.
3. **Validate** — catch data quality issues BEFORE they reach the fact table.
4. **Transform** — only clean, validated data enters the fact table.
5. **Audit** — only logs SUCCESS if everything above passed.

### Key DAG Parameters Explained

```python
schedule_interval="0 13 * * 1-5"  # Mon-Fri at 1:00 PM UTC = 6:30 PM IST
```
- BSE closes at 3:30 PM IST, Bhavcopy is published by ~5:00 PM IST.
- We schedule at 6:30 PM IST to give BSE enough time to publish.
- `1-5` means Monday through Friday only.

```python
catchup=True
```
- **Critical for backfill!** When you first deploy the DAG with a `start_date` in the past, Airflow will automatically create DAG runs for every missed schedule interval.
- This is how we load 1 year of historical data.

```python
max_active_runs=3
```
- During backfill, Airflow would try to run all 250+ historical dates simultaneously.
- We limit to 3 parallel runs to avoid overwhelming BSE's servers and our database.

```python
retries=3, retry_delay=timedelta(minutes=5), retry_exponential_backoff=True
```
- Network issues are common when downloading from external sites.
- Exponential backoff: 5 min → 10 min → 20 min (capped at 30 min).

### Key Interview Answer:
> "The DAG uses a linear dependency chain where each task must succeed before the next runs. I enabled `catchup=True` for backfilling historical data, limited parallel runs to avoid overloading the source, and configured exponential backoff retries for network resilience. The schedule runs on weekdays only since BSE is closed on weekends."

---

## 3. Data Ingestion (Extract)

### How does the download work?

BSE publishes Bhavcopy files with a date-encoded filename:
```
https://www.bseindia.com/download/BhavCopy/Equity/EQ_ISINCODE_020624.CSV
```
- The date format is `DDMMYY` (02 June 2024 = `020624`).

### Handling missing days
```python
def _is_trading_day(d: date) -> bool:
    return d.weekday() < 5  # Mon=0 … Fri=4
```
- **Weekends**: Skipped immediately (no HTTP request needed).
- **Holidays**: BSE returns HTTP 404. We catch this and log it — not an error.
- **Why not maintain a holiday calendar?** Indian market holidays change yearly. Relying on HTTP responses is more robust than maintaining a static list.

### Multiple download strategies
```python
# Strategy 1: Direct CSV
csv_url = "EQ_ISINCODE_{date}.CSV"

# Strategy 2: ZIP archive
zip_url = "eq{date}_csv.zip"
```
- BSE sometimes changes file formats. We try CSV first, then ZIP.
- If both fail, we assume it's a holiday and skip gracefully.

### Key Interview Answer:
> "I implemented a resilient download strategy that tries multiple URL formats and gracefully handles missing data. Weekends are skipped without making HTTP requests, and holidays are detected via HTTP 404 responses rather than maintaining a static holiday calendar, which would need yearly updates."

---

## 4. Staging Table Design

### Schema
```sql
CREATE TABLE stg_bhavcopy (
    id              BIGSERIAL PRIMARY KEY,
    sc_code         VARCHAR(20),
    sc_name         VARCHAR(200),
    ...
    trading_date    DATE,
    load_timestamp  TIMESTAMP DEFAULT NOW()
);
```

### Why a staging table?
1. **Preserves raw data** — if transformation logic changes, we can re-process from staging.
2. **Debugging** — we can compare raw vs. transformed data.
3. **Decouples ingestion from transformation** — each can fail independently.

### Idempotency: DELETE + INSERT
```python
# Step 1: Delete existing data for this date
cur.execute("DELETE FROM stg_bhavcopy WHERE trading_date = %s", (trade_date,))

# Step 2: Bulk insert new data
execute_values(cur, insert_sql, values)
```
- **Why not TRUNCATE?** TRUNCATE removes ALL data. DELETE removes only the target date.
- **Why not UPSERT?** Staging has no unique business key (a stock could have multiple entries if BSE's file has duplicates). DELETE + INSERT is simpler.
- **Idempotent**: Running for the same date twice produces the same result.

### Key Interview Answer:
> "The staging table mirrors the raw CSV exactly. I use DELETE + INSERT for the target date to ensure idempotency — re-running for the same date always produces the same result. I chose this over TRUNCATE because I only want to affect the specific date being processed, not the entire table."

---

## 5. Fact Table Design

### Schema
```sql
CREATE TABLE fact_stock_prices (
    id                      BIGSERIAL,
    symbol                  VARCHAR(20) NOT NULL,
    trade_date              DATE NOT NULL,
    open_price              NUMERIC(18, 4),
    close_price             NUMERIC(18, 4),
    volume                  BIGINT,
    avg_close_last_3_days   NUMERIC(18, 4),
    ...
    PRIMARY KEY (id, trade_date)
) PARTITION BY RANGE (trade_date);
```

### Why UPSERT (ON CONFLICT)?
```sql
INSERT INTO fact_stock_prices (...) SELECT ... FROM stg_bhavcopy
ON CONFLICT (symbol, trade_date)
DO UPDATE SET close_price = EXCLUDED.close_price, ...
```
- **No duplicates**: The unique constraint on `(symbol, trade_date)` prevents duplicate rows.
- **Idempotent**: Re-running updates existing rows instead of failing or duplicating.
- **`EXCLUDED`**: A PostgreSQL keyword that refers to the row that would have been inserted.

### Why NUMERIC(18,4) for prices?
- `FLOAT` has floating-point precision issues (e.g., `0.1 + 0.2 ≠ 0.3`).
- `NUMERIC(18,4)` stores exact decimal values — essential for financial data.
- 18 digits total, 4 after decimal point → handles prices up to 99,999,999,999,999.9999.

### Key Interview Answer:
> "The fact table uses INSERT ON CONFLICT (upsert) for idempotent loads — re-processing the same date updates existing rows instead of creating duplicates. I use NUMERIC type for prices instead of FLOAT to avoid floating-point precision errors, which is critical for financial data."

---

## 6. SQL Window Functions — Rolling Average

### The Requirement
> Add a column `avg_close_last_3_days`: Rolling average of the **previous 3 trading days** (excluding current day).

### The SQL
```sql
AVG(close_price) OVER (
    PARTITION BY symbol
    ORDER BY trade_date
    ROWS BETWEEN 3 PRECEDING AND 1 PRECEDING
) AS avg_close_3d
```

### Line-by-line explanation:

| Clause | Meaning |
|---|---|
| `AVG(close_price)` | Calculate the average of close prices |
| `OVER (...)` | This is a window function (not a GROUP BY aggregate) |
| `PARTITION BY symbol` | Calculate separately for each stock |
| `ORDER BY trade_date` | Order rows by date within each partition |
| `ROWS BETWEEN 3 PRECEDING` | Start the window 3 rows before the current row |
| `AND 1 PRECEDING` | End the window 1 row before the current row (excludes current) |

### How it handles edge cases:

**Missing dates (weekends/holidays)**:
- The table only contains rows for actual trading days.
- `ROWS BETWEEN` operates on physical rows, not calendar dates.
- So "3 preceding rows" means "3 previous trading days" automatically.

**First few rows (not enough data)**:
- For the first stock entry, there are 0 preceding rows → result is NULL.
- For the second entry, there is 1 preceding row → average of 1 value.
- For the third entry, there are 2 preceding rows → average of 2 values.
- From the fourth entry onward, we get a full 3-day average.

### Example:

| trade_date | close_price | Window Rows | avg_close_last_3_days |
|---|---|---|---|
| 2024-06-03 (Mon) | 100 | (none) | NULL |
| 2024-06-04 (Tue) | 105 | [100] | 100.00 |
| 2024-06-05 (Wed) | 102 | [100, 105] | 102.50 |
| 2024-06-06 (Thu) | 108 | [100, 105, 102] | 102.33 |
| 2024-06-07 (Fri) | 110 | [105, 102, 108] | 105.00 |
| 2024-06-10 (Mon) | 112 | [102, 108, 110] | 106.67 |

Notice: June 7 (Fri) → June 10 (Mon) — weekend is skipped naturally.

### Why not RANGE instead of ROWS?
- `RANGE BETWEEN INTERVAL '3 days' PRECEDING` would use **calendar** days.
- If a holiday falls in between, you'd get fewer than 3 data points.
- `ROWS BETWEEN 3 PRECEDING` always uses exactly 3 previous rows (trading days).

### Key Interview Answer:
> "I use a SQL window function with `ROWS BETWEEN 3 PRECEDING AND 1 PRECEDING` to compute the rolling average. The key insight is using ROWS instead of RANGE — ROWS operates on physical rows (actual trading days), so weekends and holidays are handled automatically without any special logic. The first few rows naturally return NULL when there aren't enough preceding values."

---

## 7. Incremental ETL & Idempotency

### What is Incremental Loading?
Instead of reloading all 1 year of data every day, we only load **new data** (delta load).

### How it works:
```python
# Query: What was the last successfully processed date?
last_date = get_last_successful_date("bse_bhavcopy_pipeline")

# If last_date is 2024-06-05, we only process 2024-06-06 onward
```

The audit table (`etl_audit_log`) tracks the last successful date:
```sql
SELECT MAX(execution_date)
FROM etl_audit_log
WHERE job_name = 'bse_bhavcopy_pipeline'
  AND status = 'SUCCESS';
```

### What is Idempotency?
> Running the same operation multiple times produces the same result.

| Operation | Strategy | How |
|---|---|---|
| Staging load | DELETE + INSERT | Delete existing rows for the date, then insert |
| Fact load | UPSERT (ON CONFLICT) | Insert or update existing rows |
| Audit log | Always INSERT new row | Each run creates a new log entry |

### Why is idempotency critical?
1. **Retries**: If a task fails and Airflow retries it, the retry shouldn't create duplicate data.
2. **Manual re-runs**: An operator might manually trigger a past date.
3. **Backfill**: Loading historical data should be safe to run multiple times.

### Key Interview Answer:
> "Incremental loading is driven by the audit table — I query the last successfully processed date and only load new data beyond that. Idempotency is ensured through DELETE + INSERT on staging and UPSERT on the fact table. This means retries, manual re-runs, and backfills are all safe — running the same date twice produces identical results without duplicates."

---

## 8. Audit Logging

### Table Schema
```sql
CREATE TABLE etl_audit_log (
    id                          BIGSERIAL PRIMARY KEY,
    job_name                    VARCHAR(100) NOT NULL,
    execution_date              DATE,
    last_successful_run_date    DATE,
    rows_processed              INTEGER DEFAULT 0,
    status                      VARCHAR(20) CHECK (status IN ('RUNNING', 'SUCCESS', 'FAILED')),
    error_message               TEXT,
    run_timestamp               TIMESTAMP DEFAULT NOW(),
    duration_seconds            NUMERIC(10, 2)
);
```

### Lifecycle:
1. **RUNNING**: Logged when the pipeline starts.
2. **SUCCESS**: Updated when all tasks complete.
3. **FAILED**: Updated if any task fails (captures error message).

### What the audit table enables:
- **Incremental loads**: `MAX(execution_date) WHERE status = 'SUCCESS'`
- **Monitoring**: How long did each run take? How many rows?
- **Debugging**: What went wrong? (`error_message`)
- **SLA tracking**: Are runs completing on time?

### Key Interview Answer:
> "The audit table serves dual purposes: it drives incremental loading by tracking the last successful date, and it provides full pipeline observability — status, duration, row counts, and error messages. Every run creates a log entry, even failures, so we have a complete history of pipeline executions."

---

## 9. Data Quality & Validation

### Checks Implemented

| Check | Why | Action |
|---|---|---|
| NULL in `sc_code` | Can't identify the stock | Filter out in transformation |
| NULL in `close_price` | Core metric missing | Filter out in transformation |
| NULL in `trading_date` | Can't partition/index | **FAIL the task** (critical) |
| Duplicates in staging | BSE file might have dupes | Log warning (handled by UPSERT) |
| High < Low | Data corruption | Log warning |
| Negative prices | Data corruption | Log warning |
| Row count mismatch | Transformation dropped rows | Log with explanation |

### Why validate BEFORE transformation?
- Catches issues early — before bad data enters the fact table.
- Allows different severity levels: warnings vs. hard failures.
- Makes debugging easier — "the problem was in the raw data, not my transformation."

### Key Interview Answer:
> "I implemented a validation gate between staging and transformation. Critical issues like NULL trading dates fail the pipeline, while non-critical issues like zero-volume trades are logged as warnings. This prevents bad data from reaching the fact table while still being flexible enough to handle real-world data quirks."

---

## 10. Indexing & Partitioning

### Indexes

```sql
-- Staging: query by date for incremental loads
CREATE INDEX idx_stg_bhavcopy_trading_date ON stg_bhavcopy (trading_date);

-- Fact: primary lookup pattern
CREATE INDEX idx_fact_symbol_date ON fact_stock_prices (symbol, trade_date);

-- Fact: time-range queries
CREATE INDEX idx_fact_trade_date ON fact_stock_prices (trade_date);

-- Unique constraint (also an index) — prevents duplicates
CREATE UNIQUE INDEX uq_fact_symbol_trade_date ON fact_stock_prices (symbol, trade_date);
```

### Why these indexes?
- **Trading date index on staging**: The DELETE statement uses `WHERE trading_date = ?`.
- **Composite (symbol, trade_date)**: The window function `PARTITION BY symbol ORDER BY trade_date` benefits from this.
- **Unique index**: Enforces the business rule (one row per stock per day) and enables `ON CONFLICT`.

### Partitioning

```sql
CREATE TABLE fact_stock_prices (...) PARTITION BY RANGE (trade_date);
```

**How it works**:
- Data is physically split into monthly tables: `fact_stock_prices_2024_06`, `fact_stock_prices_2024_07`, etc.
- When you query `WHERE trade_date = '2024-06-15'`, PostgreSQL only scans the June 2024 partition.

**Benefits**:
- **Query performance**: Date-range queries scan fewer rows.
- **Maintenance**: Drop an old month's data by detaching the partition (instant vs. DELETE).
- **Vacuum efficiency**: Each partition is vacuumed independently.

**Auto-creation**:
```sql
CREATE OR REPLACE FUNCTION create_monthly_partition(table_name TEXT, start_date DATE)
RETURNS VOID AS $$ ... $$;
```
- The transformation script calls this before inserting to ensure the partition exists.
- Pre-creates partitions for 14 months back + 2 months ahead.

### Key Interview Answer:
> "I use monthly range partitioning on the fact table because our queries are almost always date-based. This enables partition pruning — a query for June 2024 only scans that month's partition, not the entire table. Partitions are created automatically via a helper function, so we never hit an 'insert into non-existent partition' error."

---

## 11. Error Handling & Retries

### Airflow-level
```python
retries=3
retry_delay=timedelta(minutes=5)
retry_exponential_backoff=True
max_retry_delay=timedelta(minutes=30)
```

### Script-level
```python
try:
    # ... database operations ...
    conn.commit()
except Exception:
    conn.rollback()  # Never leave a transaction half-committed
    raise            # Re-raise so Airflow marks the task as FAILED
finally:
    conn.close()     # Always close the connection
```

### Partial failures
- If `transform_to_fact` fails, `update_audit_log` doesn't run (dependency).
- On retry, `transform_to_fact` re-runs safely because of UPSERT.
- The audit table shows RUNNING (from initial attempt) — no false SUCCESS.

### Key Interview Answer:
> "Error handling operates at two levels: Airflow provides retries with exponential backoff for transient failures like network issues, while the Python code uses try/commit/rollback/finally to ensure database transactions are atomic. Partial failures are safe because each task is idempotent — a retry won't corrupt data."

---

## 12. Bonus: Volatility Query

### The Question
> "Find top 5 stocks with highest 10-day volatility in the last 3 months."

### The SQL
```sql
WITH daily_returns AS (
    -- Step 1: Compute daily percentage return
    SELECT symbol, trade_date,
           (close_price - prev_close) / prev_close * 100 AS daily_return_pct
    FROM fact_stock_prices
    WHERE trade_date >= CURRENT_DATE - INTERVAL '3 months'
),
rolling_vol AS (
    -- Step 2: Compute 10-day rolling standard deviation
    SELECT symbol,
           STDDEV(daily_return_pct) OVER (
               PARTITION BY symbol
               ORDER BY trade_date
               ROWS BETWEEN 9 PRECEDING AND CURRENT ROW
           ) AS volatility_10d
    FROM daily_returns
)
-- Step 3: Get the most recent volatility for each stock, rank by highest
SELECT DISTINCT ON (symbol) symbol, volatility_10d
FROM rolling_vol
ORDER BY symbol, trade_date DESC;
```

### What is volatility?
- **Volatility** = how much a stock's price varies over time.
- Measured as the **standard deviation of daily returns**.
- Higher volatility → more risk (but also more opportunity).

### Why STDDEV over a window?
- `STDDEV(return) OVER (ROWS BETWEEN 9 PRECEDING AND CURRENT ROW)` gives a 10-day rolling standard deviation.
- `DISTINCT ON (symbol)` picks the most recent window for each stock.

### Key Interview Answer:
> "Volatility is the standard deviation of daily percentage returns. I use a 10-day rolling window via STDDEV as a window function, then pick the most recent value per stock using DISTINCT ON. This is done entirely in SQL — no Python loops — which is more efficient and what the interviewer is looking for."

---

## 13. Common Interview Questions & Answers

### Q: "Why not just use a Python script instead of Airflow?"
> "Airflow provides scheduling, dependency management, retries, monitoring, and backfill capabilities out of the box. A plain Python script would need all of this implemented manually, and you'd lose the DAG visualisation, task-level logging, and the ability to retry individual steps."

### Q: "What happens if BSE changes their file format?"
> "The column mapping is centralised in `pipeline_config.py`. If BSE adds or renames columns, I only need to update one dictionary. The staging load also strips whitespace from column names and handles case-insensitive matching to be resilient to minor format changes."

### Q: "How would you handle 10 years of historical data?"
> "Monthly partitioning already handles this well. For the initial backfill, I'd increase `max_active_runs` and use Airflow's `backfill` command. For very large volumes, I'd consider using COPY instead of INSERT for bulk loading, and might add batch processing (e.g., load one month at a time)."

### Q: "What if two Airflow runs try to write to the same date?"
> "The unique constraint on `(symbol, trade_date)` and the UPSERT pattern prevent duplicate rows regardless of concurrency. The staging DELETE + INSERT is wrapped in a transaction, so it's atomic."

### Q: "How would you add a new data source (e.g., NSE)?
> "The modular design makes this straightforward:
> 1. Add a new download script for NSE.
> 2. The staging and fact tables already have generic column names.
> 3. Create a new DAG (or add a branch in the existing one).
> 4. Reuse the same validation and audit infrastructure."

### Q: "Why PostgreSQL and not a data warehouse like BigQuery?"
> "For this volume (a few thousand rows per day), PostgreSQL is simpler, cheaper, and sufficient. The partitioning and indexing I've implemented would easily handle 10+ years of data. For larger-scale analytics (billions of rows, cross-market analysis), I'd consider a columnar store like BigQuery or Redshift."

### Q: "What monitoring would you add in production?"
> "Beyond the audit table, I'd add:
> 1. Airflow email alerts on failure
> 2. Data freshness checks (alert if today's data isn't loaded by 8 PM)
> 3. Row-count anomaly detection (alert if today has 50% fewer stocks than usual)
> 4. Dashboard on the audit table (track success rate, duration trends)"

### Q: "Explain the difference between ROWS and RANGE in window functions."
> "ROWS BETWEEN operates on physical row positions — '3 PRECEDING' means the 3 rows before the current row, regardless of their values. RANGE BETWEEN operates on the actual values of the ORDER BY column — useful for time intervals, but it would include all rows within the range (potentially more or fewer than 3 if there are duplicate dates or gaps). For this use case, ROWS is correct because we want exactly 3 previous trading days."

---

## 14. Mistakes to Avoid

The assignment document explicitly lists these — make sure you can explain why each is bad:

| Mistake | Why It's Bad | Our Solution |
|---|---|---|
| Hardcoded dates | Breaks on any other date; no backfill | Config-driven + Airflow execution_date |
| No incremental logic | Reprocesses everything daily; slow | Audit table tracks last processed date |
| Python doing SQL work | Slow, memory-hungry, no SQL skills shown | All transformations in SQL |
| No audit tracking | Can't debug failures, no observability | Full audit table with RUNNING/SUCCESS/FAILED |
| Duplicate data on rerun | Data corruption | UPSERT + DELETE-INSERT patterns |
| Poor DAG design (single task) | No modularity, can't retry individual steps | 5 modular tasks with clear dependencies |

---

## Final Tip for the Interview

When presenting this project:
1. **Start with the architecture diagram** — show you think at a system level.
2. **Highlight idempotency** — this is the #1 thing interviewers check.
3. **Show the SQL window function** — explain ROWS vs RANGE.
4. **Demonstrate backfill** — show `catchup=True` and the backfill command.
5. **Mention what you'd add** — monitoring, alerting, CI/CD, data quality framework.

Good luck! 🎯
