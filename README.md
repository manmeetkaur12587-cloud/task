# BSE Bhavcopy ETL Pipeline

A production-grade ETL pipeline using **Apache Airflow** and **PostgreSQL** to ingest, transform, and analyse BSE Bhavcopy data for the Equity Segment (Cash Market).

## Architecture

```
BSE Website (CSV)
       │
       ▼
┌──────────────┐      ┌──────────────┐      ┌───────────────────┐
│   Download   │ ──▶  │   Staging    │ ──▶  │   Fact Table      │
│  Bhavcopy    │      │ stg_bhavcopy │      │ fact_stock_prices  │
│  (CSV/ZIP)   │      │  (raw data)  │      │ (cleaned + rollAvg)│
└──────────────┘      └──────────────┘      └───────────────────┘
       │                                            │
       ▼                                            ▼
┌──────────────┐                           ┌────────────────┐
│  Validation  │                           │  Analytics     │
│  (DQ checks) │                           │  (volatility,  │
│              │                           │   summaries)   │
└──────────────┘                           └────────────────┘
       │
       ▼
┌──────────────┐
│  Audit Log   │
│etl_audit_log │
└──────────────┘
```

## Airflow DAG

```
download_bhavcopy ➔ load_to_staging ➔ validate_data ➔ transform_to_fact ➔ update_audit_log
```

- **Schedule**: Weekdays at 6:30 PM IST (after BSE market close)
- **Backfill**: Enabled (`catchup=True`) for 1 year of historical data
- **Retries**: 3 retries with exponential backoff (5 min → 30 min)

## Quick Start

### Prerequisites
- Docker & Docker Compose

### Steps

```bash
# 1. Clone the repository
git clone <repo-url>
cd bse-bhavcopy-pipeline

# 2. Start all services
docker-compose up -d

# 3. Wait for initialization (~30 seconds)
docker-compose logs -f airflow-init

# 4. Access Airflow UI
open http://localhost:8080
# Login: admin / admin

# 5. Enable the DAG
# In the Airflow UI, toggle ON the "bse_bhavcopy_pipeline" DAG

# 6. (Optional) Trigger a backfill for historical data
docker-compose exec airflow-scheduler \
  airflow dags backfill bse_bhavcopy_pipeline \
  --start-date 2024-06-01 \
  --end-date 2025-06-01

# 7. Connect to PostgreSQL to inspect data
docker-compose exec postgres psql -U airflow -d bse_bhavcopy
```

### Verify Data

```sql
-- Check staging data
SELECT COUNT(*), trading_date FROM stg_bhavcopy GROUP BY trading_date ORDER BY trading_date DESC LIMIT 5;

-- Check fact table
SELECT symbol, trade_date, close_price, avg_close_last_3_days FROM fact_stock_prices ORDER BY trade_date DESC LIMIT 10;

-- Check audit log
SELECT * FROM etl_audit_log ORDER BY run_timestamp DESC LIMIT 5;

-- Top 5 volatile stocks (bonus query)
-- See sql/transformations.sql, section 4
```

## Project Structure

```
bse-bhavcopy-pipeline/
├── dags/
│   └── bse_bhavcopy_dag.py          # Airflow DAG definition
├── scripts/
│   ├── download_bhavcopy.py          # Step 1: Data ingestion
│   ├── load_staging.py               # Step 2: Load into staging
│   ├── transform_to_fact.py          # Step 3: Transform → fact table
│   ├── audit_logger.py               # Audit log management
│   ├── data_validation.py            # Data quality checks
│   └── analytics.py                  # Bonus analytical queries
├── sql/
│   ├── init_schema.sql               # DDL: tables, indexes, partitions
│   └── transformations.sql           # Standalone SQL transformations
├── config/
│   └── pipeline_config.py            # Centralised configuration
├── docker-compose.yml                # Docker orchestration
├── Dockerfile                        # Airflow image with dependencies
├── requirements.txt                  # Python dependencies
├── .env                              # Environment variables
├── EXPLANATIONS.md                   # Detailed interview prep guide
└── README.md                         # This file
```

## Design Decisions

| Decision | Rationale |
|---|---|
| **DELETE + INSERT** for staging | Simple idempotency — same date always produces same result |
| **UPSERT (ON CONFLICT)** for fact | Prevents duplicates, handles re-runs gracefully |
| **SQL window functions** for rolling avg | Per the requirement: "Use SQL window functions, not Python loops" |
| **Monthly range partitioning** | Efficient pruning for date-range queries on large tables |
| **Audit table for incremental logic** | Single source of truth for pipeline state — no external dependencies |
| **Config-driven design** | All URLs, paths, column maps in `pipeline_config.py` — nothing hardcoded |
| **Multiple download strategies** | Tries CSV first, falls back to ZIP — handles BSE format changes |
| **Exponential backoff retries** | Production resilience — network issues don't crash the pipeline |

## Assumptions

1. BSE publishes Bhavcopy after market close (~3:30 PM IST); DAG runs at 6:30 PM IST.
2. Weekends (Sat/Sun) have no Bhavcopy data. Indian market holidays are handled via HTTP 404.
3. The CSV format uses `SC_CODE` as the primary identifier for stocks.
4. `avg_close_last_3_days` uses the previous 3 *trading* days (not calendar days), which naturally handles weekends/holidays since we only have rows for actual trading days.
5. The `prev_close` column from BSE is used directly (rather than computing it from the previous day's close).

## Common Interview Questions

See **[EXPLANATIONS.md](./EXPLANATIONS.md)** for a comprehensive guide covering:
- Every design decision with trade-off analysis
- SQL window function explanations
- Idempotency and incremental load patterns
- Error handling strategies
- How to extend the pipeline
