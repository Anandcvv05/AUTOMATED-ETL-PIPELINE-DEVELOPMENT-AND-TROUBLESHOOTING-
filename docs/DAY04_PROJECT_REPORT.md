# NovaMart Automated ETL Pipeline — Day 04 Project Report

**Project:** Automated ETL Pipeline Development and Troubleshooting (NovaMart)  
**Date:** 2026-12-24  
**Database:** `NovaMart_ETL_DB` (MySQL Server 8.0.46)  
**Runtime:** Python 3.11.9 | Pandas 3.1.1 | MySQL Connector 26.10.0 | SQLAlchemy 2.1.10  
**Branch:** `member4-monitoring-reporting`

---

## 1. Executive Summary

Day 04 completes the end-to-end **NovaMart Automated ETL Pipeline** by integrating all four team members' modules behind a single 9-step orchestrator (`main.py`) with automated ETL audit logging, source-to-warehouse data reconciliation, post-load integrity checks, data quality scoring, pipeline run summaries, failure monitoring, and 10 MySQL 8.0 business & data-quality reporting queries.

All **12/12 automated tests** pass live against **MySQL Server 8.0.46**, and live duplicate-batch reruns confirm idempotent loading (`0` duplicate `order_id`s, `net_sales = 62,681.00` reconciled with `0.00` discrepancy).

---

## 2. Team Roles & Integrated Pipeline

| Member | Name | Responsibility | Primary Deliverables |
|---|---|---|---|
| Member 1 | Jabi | Data Extraction & Source Profiling | `extract.py`, `config.json`, `profiling_report.csv`, `data/raw/`, `data/extracted/` |
| Member 2 | Tanya | Data Validation & Transformation | `validate.py`, `transform.py`, `valid_sales.csv`, `rejected_records.csv`, `data/transformed/` |
| Member 3 | Anand | MySQL Database & ETL Loading | `sql/database_schema.sql`, `sql/verification_queries.sql`, `python/db_connection.py`, `python/load.py` |
| Member 4 | Lokeshwar | ETL Monitoring, Reconciliation & Reporting | `src/audit.py`, `src/reconciliation.py`, `src/reporting.py`, `sql/reporting_queries.sql`, `main.py`, `tests/test_member4.py`, `reports/*.csv` |

---

## 3. Architecture & Execution Flow

![NovaMart ETL Architecture & Workflow](architecture_workflow.png)

### 9-Step Automated Execution Order (`main.py`)
1. **Extract data** — Member 1 (`extract.extract_data`) extracts and profiles all 4 source CSVs.
2. **Validate data** — Member 2 (`validate.validate_sales_data`) separates valid and rejected rows with reason codes.
3. **Transform data** — Member 2 (`transform.py`) cleans masters and computes `gross_amount` and `net_sales`.
4. **Load data into MySQL** — Member 3 (`python/load.py` & `python/db_connection.py`) performs transactional upsert loading into `NovaMart_ETL_DB`.
5. **Record ETL audit information** — Member 4 (`src/audit.py`) updates `etl_run_log` with `end_time`, `status`, counts, and `error_details` (or JSONL fallback if DB is unreachable).
6. **Perform reconciliation** — Member 4 (`src/reconciliation.py`) validates row counts, duplicates, missing/extra orders, FK references, and `net_sales` totals → `reports/reconciliation_report.csv`.
7. **Generate data quality scorecard** — Member 4 (`src/reporting.py`) calculates percentages and defect counts → `reports/quality_scorecard.csv`.
8. **Generate pipeline run summary** — Member 4 (`src/reporting.py`) exports run history with computed `duration` → `reports/pipeline_run_summary.csv`.
9. **Perform post-load validation** — Member 4 (`src/reconciliation.py`) validates warehouse integrity and sales math → `reports/post_load_validation.csv`.

---

## 4. Testing & Validation Results

### 4.1 Automated Test Suite (`python -m unittest tests/test_member4.py -v`)
Result: **12 passed, 0 failed, 0 skipped** (`1.729s`) against live **MySQL Server 8.0.46**.

| Test | Scenario | Result | Key Verification |
|---|---|---|---|
| `test_01` | Successful pipeline execution | PASS | 50 source, 35 valid, 15 rejected, 35 loaded, `net_sales = 62,681.00` |
| `test_02` | Failed pipeline (missing source) | PASS | `status=failed`, error logged to summary CSV |
| `test_03` | Duplicate batch idempotency | PASS | Rerun: `0` inserted, `35` updated, `0` duplicate `order_id`s |
| `test_04` | Second batch (old + new order IDs) | PASS | `2` updated, `2` inserted, `37` total warehouse rows |
| `test_05` | Missing reference detection | PASS | Detects invalid customer, product, and store references |
| `test_06` | Incorrect `net_sales` detection | PASS | Flags both total and row-level `net_sales` discrepancies |
| `test_07` | Partial load reconciliation | PASS | Detects 3 missing order IDs and sets `partial_success` |
| `test_08` | Database connection failure | PASS | `status=failed`, saved to fallback audit log & summary CSV |
| `test_09` | Audit logging lifecycle | PASS | `running` → `success` / `failed`, duration math, invalid status rejected |
| `test_10` | Report generation & empty safety | PASS | All 4 CSV schemas, exact scorecard math, empty DataFrame safety |
| `test_11` | SQL query logic verification | PASS | All 10 parsed queries executed against schema mirror |
| `test_12` | Live MySQL 8.0.46 SQL reports | PASS | All 10 queries in `sql/reporting_queries.sql` executed live |

### 4.2 Live MySQL 8.0.46 Pipeline Executions

| Run | Run ID | Status | Source | Valid | Rejected | Loaded | Inserted | Updated | Duration (s) | Reconciliation | Post-Load |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---|---|
| Run 1 (initial) | `66c27107-6806-4b90-adbc-ab78cbb05808` | `success` | 50 | 35 | 15 | 35 | 35 | 0 | 0.2583 | PASS | PASS |
| Run 2 (rerun) | `93bc2a78-8e31-4d83-b966-ff3483f93f82` | `success` | 50 | 35 | 15 | 35 | 0 | 35 | 0.3447 | PASS | PASS |
| Run 3 (live demo) | `fae6202a-731d-4937-aae3-62c7791e79be` | `success` | 50 | 35 | 15 | 35 | 0 | 35 | 0.2321 | PASS | PASS |

### 4.3 Data Quality Scorecard (`reports/quality_scorecard.csv`)

| Metric | Value |
|---|---:|
| Total source rows | 50 |
| Valid rows | 35 |
| Rejected rows | 15 |
| Duplicate rows (`order_id`) | 2 (`ORD1005`, `ORD1012`) |
| Missing mandatory values | 2 (blank `order_id`, blank `order_date`) |
| Invalid references | 3 (`CUST999`, `PROD999`, `STR999`) |
| Inactive product refs | 1 (`PROD033`, `active_flag='N'`) |
| Valid percentage | `70.0%` |
| Rejected percentage | `30.0%` |

### 4.4 Execution Screenshots

- Live End-to-End Pipeline Execution: [01_live_pipeline_execution.png](screenshots/01_live_pipeline_execution.png)
- Automated Test Suite (12/12 PASS): [02_unit_tests_12_of_12.png](screenshots/02_unit_tests_12_of_12.png)
- Reconciliation & Post-Load Validation: [03_reconciliation_and_post_load.png](screenshots/03_reconciliation_and_post_load.png)
- Live MySQL 8.0.46 Reporting Queries (Part 1): [04_mysql_reporting_queries.png](screenshots/04_mysql_reporting_queries.png)
- Live MySQL 8.0.46 Reporting Queries (Part 2): [05_mysql_reporting_queries_part2.png](screenshots/05_mysql_reporting_queries_part2.png)

---

## 5. Errors Faced & Solutions Implemented

| # | Error / Issue Encountered | Root Cause | Solution Implemented |
|---|---|---|---|
| 1 | `ModuleNotFoundError: No module named 'src'` when running `python src/reporting.py` | Project root was not on `sys.path` during direct script execution | Added `PROJECT_ROOT` to `sys.path` at module import time in `src/reporting.py` |
| 2 | SQL parser split Report 6 mid-query (`sqlite3.OperationalError: unrecognized token: "'"`) | Naive `block.split(";")` split inside `CONCAT_WS('; ', ...)` string literal | Implemented quote-aware `_split_sql_statements()` in `src/reporting.py` ignoring `;` inside quotes |
| 3 | `ProgrammingError: 1054 (42S22): Unknown column 'nan' in 'field list'` on live MySQL 8.0.46 | Pandas 3.1.1 coerced Python `None` back to `NaN` in typed columns, which `mysql-connector-python` rendered as bare `nan` | Rebuilt `_df_for_mysql()` in `main.py` using `dtype=object` records so blank values remain Python `None` (SQL `NULL`) |
| 4 | `DatabaseError: 2017 (HY000): Can't open named pipe to host: .` before `.env` configuration | Missing local `.env` caused MySQL connector to default to local named pipe | Configured local gitignored `.env` (`DB_HOST`, `DB_PORT`, `DB_USER`, `DB_PASSWORD`, `DB_NAME`) and verified fallback JSONL audit logging when DB is unavailable |
| 5 | Post-load console summary printed `PASS` when `loaded=0` | `run_post_load_validation` emits `WARN` (not `FAIL`) for 0 rows | Updated `main.py` console output to display `WARN (no rows loaded)` whenever `records_checked == 0` |
| 6 | Unit tests (`test_02`, `test_08`) accidentally wrote to live MySQL `etl_run_log` | `finalize_audit_run` / `fetch_audit_runs` fell back to default `.env` connection when `connection=None` | Threaded `connection_factory` cleanly through `src/audit.py`, `src/reporting.py`, and `main.py`, and cleaned up the 2 leaked test rows |
| 7 | `requirements.txt` was empty (0 bytes) | Missing dependency list in repository | Populated `requirements.txt` with `pandas`, `mysql-connector-python`, `python-dotenv`, and `SQLAlchemy` |
