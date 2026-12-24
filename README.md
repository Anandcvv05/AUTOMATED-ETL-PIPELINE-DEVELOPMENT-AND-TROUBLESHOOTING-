# NovaMart Automated ETL Pipeline

Automated ETL pipeline development and troubleshooting project for **NovaMart**. This repository currently contains **Member 1 (Data Extraction & Source Profiling)** and **Member 2 (Data Validation & Transformation)** deliverables, ready for Member 3 (MySQL loading).

---

## Team & Module Status

| Member | Name | Module | Status |
|---|---|---|---|
| Member 1 | Jabi | Data Extraction & Source Profiling | Completed |
| Member 2 | Tanya | Data Validation & Transformation | Completed |
| Member 3 | Anand | MySQL Database & ETL Loading | Completed |
| Member 4 | Lokeshwar | Monitoring, Reconciliation & Reporting | Completed |

---

## Pipeline Flow (Complete Members 1–4 End-to-End)

![NovaMart ETL Architecture & Workflow](docs/architecture_workflow.png)

```mermaid
flowchart LR
    A["data/raw/*.csv<br/>(4 source CSVs)"] --> B["extract.py<br/>(Member 1)"]
    B --> C["validate.py & transform.py<br/>(Member 2)"]
    C --> D["python/load.py<br/>(Member 3 -> MySQL 8.0)"]
    D --> E["src/audit.py<br/>(etl_run_log)"]
    E --> F["src/reconciliation.py<br/>(reconciliation + post-load)"]
    F --> G["src/reporting.py<br/>(scorecard + summary + 10 SQL)"]
```

## Documentation, Reports & Submission Checklist

| Checklist Item | Location |
|---|---|
| Full 9-Step Pipeline Orchestrator | [main.py](main.py) |
| Architecture / Workflow Diagram | [docs/architecture_workflow.png](docs/architecture_workflow.png) |
| Day 04 Daily Project Report | [docs/DAY04_PROJECT_REPORT.md](docs/DAY04_PROJECT_REPORT.md) |
| Member 4 Individual Contribution Report | [docs/INDIVIDUAL_CONTRIBUTION_MEMBER4.md](docs/INDIVIDUAL_CONTRIBUTION_MEMBER4.md) |
| Execution Screenshots (Member 4) | [docs/screenshots/](docs/screenshots/) (`01_live_pipeline_execution.png`–`05_mysql_reporting_queries_part2.png`) |
| Verification Screenshots (Member 3) | [docs/screenshots/](docs/screenshots/) (`database_and_tables.png`, `mysql_connection.png`, `successful_data_load.png`, `duplicate_prevention.png`, `etl_run_log_and_rerun.png`) |
| Member 4 CSV Reports | `reports/reconciliation_report.csv`, `reports/quality_scorecard.csv`, `reports/pipeline_run_summary.csv`, `reports/post_load_validation.csv` |
| MySQL 8.0 Reporting Queries (10 queries) | [sql/reporting_queries.sql](sql/reporting_queries.sql) |
| Member 4 Automated Tests (12/12 PASS) | [tests/test_member4.py](tests/test_member4.py) |

---

## Repository Structure (Up to Member 2)

```text
.
├── config.json                        # Central pipeline paths, schemas & validation thresholds
├── extract.py                         # Member 1: Source extraction & profiling
├── profiling_report.csv               # Member 1: Column-level profiling metrics
├── HANDOVER_MEMBER_2.md               # Member 1 → Member 2 handover notes
├── validate.py                        # Member 2: Validation & rejection logging
├── transform.py                       # Member 2: Standardisation & derived calculations
├── valid_sales.csv                    # Member 2: 35 cleaned & transformed sales rows
├── rejected_records.csv               # Member 2: 15 rejected rows with rejection reasons
├── HANDOVER_MEMBER_3.md               # Member 2 → Member 3 handover notes
└── data/
    ├── raw/                           # Source CSVs (customers, products, stores, sales_orders)
    ├── extracted/                     # Raw extracted copies + extraction_manifest.json
    └── transformed/                   # Cleaned master CSVs + validation_summary.json
```

---

## Prerequisites

- Python **3.10+**
- `pandas` (`pip install pandas`)

---

## How to Run

### 1. Member 1 – Extract & Profile
```bash
python extract.py
```
Outputs: `profiling_report.csv`, `data/extracted/*_extracted.csv`, and `data/extracted/extraction_manifest.json`.

### 2. Member 2 – Validate Only
```bash
python validate.py
```
Optional flags:
- `--run-extract`: invoke `extract.extract_data()` in memory instead of reading `data/extracted/`.
- `--no-save`: dry run without writing output files.

### 3. Member 2 – Validate & Transform (End-to-End)
```bash
python transform.py
```
Outputs:
- `valid_sales.csv`
- `rejected_records.csv`
- `data/transformed/customers_clean.csv`
- `data/transformed/products_clean.csv`
- `data/transformed/stores_clean.csv`
- `data/transformed/validation_summary.json`

---

## Member 2 Validation Rules

Every sales record is evaluated against all rules, and **all** failing reasons are recorded in `rejection_reason` (semicolon-separated):

1. **Order ID**: Must be present (`MISSING_ORDER_ID`) and unique (`DUPLICATE_ORDER_ID_EXACT`, `DUPLICATE_ORDER_ID_CONFLICT`).
2. **Order Date**: Must be present (`MISSING_ORDER_DATE`) and a valid calendar date in `YYYY-MM-DD` format (`INVALID_ORDER_DATE`).
3. **Customer Reference**: Must exist in `customers.csv` (`INVALID_CUSTOMER_REF`).
4. **Product Reference**: Must exist in `products.csv` (`INVALID_PRODUCT_REF`) and have `active_flag = Y` (`INACTIVE_PRODUCT`).
5. **Store Reference**: Must exist in `stores.csv` (`INVALID_STORE_REF`).
6. **Quantity**: Must be numeric (`NON_NUMERIC_QUANTITY`), an integer (`FRACTIONAL_QUANTITY`), and `> 0` (`INVALID_QUANTITY`).
7. **Unit Price**: Must be numeric (`NON_NUMERIC_UNIT_PRICE`) and `> 0` (`INVALID_UNIT_PRICE`).
8. **Discount**: Must be numeric (`NON_NUMERIC_DISCOUNT`), `>= 0` (`NEGATIVE_DISCOUNT`), and `<= quantity * unit_price` (`DISCOUNT_EXCEEDS_GROSS_AMOUNT`).

### Transformation Steps
- Standardises column names to lowercase `snake_case`.
- Trims whitespace and normalises casing (`customers.city`, `products.category`, `customers.email`, IDs, `active_flag`).
- Casts `quantity` to integer, `unit_price`/`discount` to 2-decimal floats, and dates to ISO `YYYY-MM-DD`.
- Computes:
  - `gross_amount = round(quantity * unit_price, 2)`
  - `net_sales = round(gross_amount - discount, 2)`

---

## Current Batch Results (`batch_2026_12_24`)

### Source Extraction (Member 1)
| Dataset | Rows | Columns | Schema Status |
|---|---:|---:|---|
| `sales_orders` | 50 | 8 | `OK` |
| `customers` | 40 | 5 | `OK` |
| `products` | 35 | 5 | `OK` |
| `stores` | 32 | 4 | `OK` |

### Validation & Transformation (Member 2)
| Metric | Value |
|---|---:|
| Source Sales Rows | 50 |
| Valid Sales Rows | 35 |
| Rejected Sales Rows | 15 (30.0%) |
| Total `gross_amount` (valid) | 66,334.00 |
| Total `discount` (valid) | 3,653.00 |
| Total `net_sales` (valid) | 62,681.00 |

---

## Handover Documentation

- [HANDOVER_MEMBER_2.md](HANDOVER_MEMBER_2.md) — Member 1 → Member 2 handover notes
- [HANDOVER_MEMBER_3.md](HANDOVER_MEMBER_3.md) — Member 2 → Member 3 handover notes (MySQL table mappings, load order, and consumption options)

## Member 3 – MySQL Data Loading & ETL Engineer

### 1. Objective

Develop a reliable MySQL data loading system for the NovaMart automated ETL pipeline, ensuring data integrity, duplicate prevention, rejected-record storage, execution logging and safe pipeline reruns.

### 2. Responsibilities

- Create the `NovaMart_ETL_DB` database.
- Design and create required MySQL tables.
- Establish Python-to-MySQL connectivity.
- Load cleaned and validated datasets.
- Prevent duplicate records during repeated executions.
- Store rejected records for investigation.
- Maintain ETL execution logs.
- Verify database loading and pipeline rerun behavior.

### 3. Database Architecture

The following tables were created:

| Table | Purpose |
|---|---|
| customers | Stores cleaned customer information |
| products | Stores cleaned product information |
| stores | Stores cleaned store information |
| sales | Stores validated sales transactions |
| rejected_records | Stores rejected transactions and rejection reasons |
| etl_run_log | Tracks pipeline execution and record counts |

Primary keys and foreign keys were implemented to maintain data integrity and relationships between tables.

### 4. Technologies Used

- Python
- Pandas
- MySQL Server
- MySQL Workbench
- MySQL Connector for Python
- Python-dotenv
- Visual Studio Code
- Git and GitHub

### 5. Files Developed

| File | Description |
|---|---|
| `python/db_connection.py` | Establishes MySQL database connectivity |
| `python/load.py` | Loads datasets into MySQL and maintains execution logs |
| `sql/database_schema.sql` | Creates the database and required tables |
| `sql/verification_queries.sql` | Contains database verification queries |
| `requirements.txt` | Contains required Python dependencies |

### 6. Data Loading Process

The data loading process performs the following operations:

1. Establishes a connection to MySQL.
2. Generates a unique ETL run ID.
3. Reads cleaned customer, product and store datasets.
4. Loads master data into MySQL.
5. Loads validated sales transactions.
6. Stores rejected transactions with rejection reasons.
7. Prevents duplicate sales records using upsert operations.
8. Records execution statistics in the ETL run log.
9. Commits successful transactions or rolls back failed transactions.

### 7. Execution Results

| Metric | First Execution | Second Execution |
|---|---:|---:|
| Source records | 50 | 50 |
| Valid records | 35 | 35 |
| Rejected records | 15 | 15 |
| Sales records inserted | 35 | 0 |
| Sales records updated | 0 | 35 |
| Execution status | SUCCESS | SUCCESS |

### 8. Duplicate Prevention

Duplicate prevention was implemented using primary keys and MySQL upsert operations.

When the pipeline is executed again, existing sales records are updated instead of creating duplicate entries.

A SQL verification query was executed to check duplicate order IDs.

**Result:** No duplicate sales records were found.

### 9. ETL Run Logging

The `etl_run_log` table maintains:

- Unique run ID
- Execution start and end time
- Source record count
- Valid record count
- Rejected record count
- Inserted record count
- Updated record count
- Execution status
- Error information

### 10. Challenges Faced and Solutions

| Challenge | Solution |
|---|---|
| Establishing Python-to-MySQL connectivity | Used MySQL Connector and environment variables |
| Preventing duplicate sales records | Implemented primary keys and upsert operations |
| Maintaining relationships between tables | Applied primary and foreign key constraints |
| Tracking multiple pipeline executions | Created ETL run logging with unique run IDs |
| Handling loading failures | Implemented transaction commit and rollback |

### 11. How to Execute

**Install dependencies:**

```bash
pip install -r requirements.txt
```

**Configure database credentials:**

Create a `.env` file locally with your MySQL connection details. Do not upload this file to GitHub.

**Create the database and tables:**

Execute `sql/database_schema.sql` in MySQL Workbench.

**Test database connectivity:**

```bash
python python/db_connection.py
```

**Execute data loading:**

```bash
python python/load.py
```

**Verify results:**

Execute the queries in `sql/verification_queries.sql`.

### 12. Key Learnings

- Python-to-MySQL integration.
- Relational database design.
- Primary and foreign key implementation.
- Duplicate prevention and idempotent loading.
- ETL execution logging.
- Transaction management.
- Database verification and troubleshooting.

### 13. Handover to Member 4

The cleaned datasets have been successfully loaded into the MySQL database.

Member 4 can proceed with:

- SQL-based business analysis.
- Data quality verification.
- ETL execution monitoring.
- Sales reporting and KPI calculations.
- Dashboard development and final reporting.

---

## Member 4 – ETL Monitoring, Reconciliation & Reporting

### 1. Responsibilities

- Implement lifecycle ETL audit logging against the existing `etl_run_log` table (`src/audit.py`).
- Perform source-to-warehouse data reconciliation and post-load validation (`src/reconciliation.py`).
- Generate the Data Quality Scorecard and Pipeline Run Summary CSVs (`src/reporting.py`).
- Author the 10 required MySQL 8.0 reporting SQL queries (`sql/reporting_queries.sql`).
- Orchestrate the complete 9-step automated ETL pipeline integrating Members 1, 2, 3, and 4 (`main.py`).
- Validate failure handling, duplicate idempotency, incremental batches, missing references, partial loads, and incorrect `net_sales` detection (`tests/test_member4.py`).

### 2. Files Created / Updated

| File | Description |
|---|---|
| `src/__init__.py` | Package marker for Member 4 modules |
| `src/audit.py` | Audit lifecycle logging (`running` -> `success` / `partial_success` / `failed`), duration calculation, MySQL `etl_run_log` persistence, and JSONL fallback log when DB is unavailable |
| `src/reconciliation.py` | Row count, duplicate, missing/extra record, FK reference, active product, `net_sales` reconciliation, and post-load warehouse checks |
| `src/reporting.py` | Quality scorecard generator, pipeline run summary generator, quote-aware SQL query parser, and MySQL 8.0 reporting runner |
| `sql/reporting_queries.sql` | 10 required MySQL 8.0 reporting queries using the actual `NovaMart_ETL_DB` schema |
| `main.py` | Full 9-step end-to-end ETL orchestrator reusing Members 1, 2, and 3 modules without duplicating them |
| `tests/test_member4.py` | Automated test suite covering all 10 required scenarios, SQL query logic verification, and live MySQL test hook |
| `requirements.txt` | Populated with `pandas`, `mysql-connector-python`, `python-dotenv`, and `SQLAlchemy` |
| `reports/quality_scorecard.csv` | Data quality metrics and valid/rejected percentages |
| `reports/pipeline_run_summary.csv` | Historical run summary with durations, counts, statuses, and errors |
| `reports/reconciliation_report.csv` | Detailed source vs valid vs rejected vs warehouse reconciliation checks |
| `reports/post_load_validation.csv` | Warehouse integrity & calculation verification checks |

### 3. Technical Implementation & Integration

- **Member 1 (`extract.py`)**: Called directly in Step 1 (`extract_data`).
- **Member 2 (`validate.py`, `transform.py`)**: Called directly in Steps 2–3 (`validate_sales_data`, `transform_sales`, `transform_customers`, `transform_products`, `transform_stores`).
- **Member 3 (`python/db_connection.py`, `python/load.py`)**: Reused directly in Step 4 (`get_connection`, `load_customers`, `load_products`, `load_stores`, `load_sales`, `load_rejected`) without modifying Member 3's files.
- **Database Schema Reuse**: Reuses existing `NovaMart_ETL_DB` tables (`customers`, `products`, `stores`, `sales`, `rejected_records`, `etl_run_log`) with zero duplicate tables and zero schema changes. Duration is computed dynamically via `TIMESTAMPDIFF(MICROSECOND, start_time, end_time) / 1000000.0`.
- **Failure Resilience**: Any fatal error (missing source file, schema error, MySQL unavailable) logs `status='failed'` with `error_details`. When MySQL cannot be reached, audit entries persist to `reports/audit_fallback_log.jsonl` and surface in `reports/pipeline_run_summary.csv`.

### 4. Execution Order (`main.py`)

1. Extract data (Member 1)
2. Validate data (Member 2)
3. Transform data (Member 2)
4. Load data into MySQL (Member 3)
5. Record ETL audit information (`src/audit.py` -> `etl_run_log`)
6. Perform reconciliation (`reports/reconciliation_report.csv`)
7. Generate data quality scorecard (`reports/quality_scorecard.csv`)
8. Generate pipeline run summary (`reports/pipeline_run_summary.csv`)
9. Perform post-load verification (`reports/post_load_validation.csv`)

### 5. Installation & Execution Commands

```bash
# Install dependencies
pip install -r requirements.txt

# Configure local .env (never commit credentials)
# DB_HOST=localhost
# DB_PORT=3306
# DB_USER=<your_mysql_user>
# DB_PASSWORD=<your_mysql_password>
# DB_NAME=NovaMart_ETL_DB

# Run the complete end-to-end ETL pipeline + 10 MySQL reporting queries
python main.py --run-reports

# Run reconciliation and post-load checks standalone against MySQL
python src/reconciliation.py

# Run quality scorecard, run summary, and SQL reporting standalone
python src/reporting.py --run-sql

# Run Member 4 automated test suite
python -m unittest tests/test_member4.py -v
```

### 6. Actual Test Results (`tests/test_member4.py` & Live MySQL 8.0.46)

Executed against live **MySQL Server 8.0.46** (`NovaMart_ETL_DB`) with `python -m unittest tests/test_member4.py -v`:

- **12 passed, 0 failed, 0 skipped** (`1.731s`)
  - `test_01_successful_pipeline_execution` — **PASS** (50 source, 35 valid, 15 rejected, 35 loaded, `net_sales = 62681.00`)
  - `test_02_failed_pipeline_missing_source` — **PASS** (`status=failed`, error logged to summary CSV)
  - `test_03_duplicate_batch_idempotency` — **PASS** (rerun: 0 inserted, 35 updated, 0 duplicate `order_id`s)
  - `test_04_second_batch_old_and_new_orders` — **PASS** (2 updated, 2 inserted, 37 total warehouse rows)
  - `test_05_missing_reference_detection` — **PASS** (flags invalid customer, product, and store references)
  - `test_06_incorrect_net_sales_detection` — **PASS** (flags both total and row-level `net_sales` mismatch)
  - `test_07_partial_load_reconciliation` — **PASS** (detects 3 missing orders and classifies `partial_success`)
  - `test_08_db_connection_failure` — **PASS** (`status=failed`, saved to fallback audit log & summary CSV)
  - `test_09_audit_logging_lifecycle` — **PASS** (`running` -> `success` / `failed`, duration calculation, invalid status rejection)
  - `test_10_report_generation_and_empty_safety` — **PASS** (all 4 CSV schemas, exact scorecard math, empty dataset safety, 10 parsed SQL queries)
  - `test_11_all_10_sql_reporting_queries_logic` — **PASS** (all 10 parsed SQL queries executed against SQLite mirror of `NovaMart_ETL_DB`)
  - `test_12_live_mysql_reporting_queries` — **PASS** (all 10 queries in `sql/reporting_queries.sql` executed live on MySQL 8.0.46)

Live end-to-end runs on `NovaMart_ETL_DB`:

| Run | Run ID | Status | Source | Valid | Rejected | Loaded | Inserted | Updated | Reconciliation | Post-Load |
|---|---|---|---:|---:|---:|---:|---:|---:|---|---|
| First live load | `66c27107-6806-4b90-adbc-ab78cbb05808` | `success` | 50 | 35 | 15 | 35 | 35 | 0 | `PASS` | `PASS` |
| Duplicate rerun | `93bc2a78-8e31-4d83-b966-ff3483f93f82` | `success` | 50 | 35 | 15 | 35 | 0 | 35 | `PASS` | `PASS` |

### 7. Sample Report Outputs (Live MySQL 8.0.46)

#### `reports/quality_scorecard.csv`
| total_rows | valid_rows | rejected_rows | duplicate_rows | missing_mandatory_values | invalid_references | inactive_product_refs | valid_percentage | rejected_percentage |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 50 | 35 | 15 | 2 | 2 | 3 | 1 | 70.0 | 30.0 |

#### `reports/pipeline_run_summary.csv` (latest runs)
| run_id | status | duration | source_count | valid_count | rejected_count | loaded_count | error_details |
|---|---|---:|---:|---:|---:|---:|---|
| `93bc2a78-8e31-4d83-b966-ff3483f93f82` | `success` | `0.0000` | 50 | 35 | 15 | 35 | |
| `66c27107-6806-4b90-adbc-ab78cbb05808` | `success` | `1.0000` | 50 | 35 | 15 | 35 | |
| `36d81463-ddaa-49f7-9564-eb40b7db38b4` | `failed` | `0.0000` | 50 | 35 | 15 | 0 | `ProgrammingError: 1054 (42S22): Unknown column 'nan' in 'field list'` |
| `348eb05d-42ef-4f44-acbe-d0822ec16fce` | `failed` | `1.0000` | 50 | 35 | 15 | 0 | `ProgrammingError: 1054 (42S22): Unknown column 'nan' in 'field list'` |
| `aed8ee2b-44ad-47b4-b825-c54d4c8d98ee` | `failed` | `0.2506` | 50 | 35 | 15 | 0 | `DatabaseError: 2017 (HY000): Can't open named pipe to host: .  pipe: MySQL (2)` |

