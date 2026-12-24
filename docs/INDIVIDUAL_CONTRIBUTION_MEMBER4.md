# Individual Contribution Report — Member 4 (Lokeshwar)

**Role:** Member 4 — ETL Monitoring, Reconciliation & Reporting  
**Project:** NovaMart Automated ETL Pipeline Development and Troubleshooting (Day 04)  
**Branch:** `member4-monitoring-reporting`

---

## 1. What I Worked On

I owned the complete **monitoring, audit logging, reconciliation, data quality scoring, post-load validation, MySQL 8.0 reporting, end-to-end orchestration, and automated testing** layer of the NovaMart ETL Pipeline, integrating cleanly with Members 1, 2, and 3 without modifying their modules or altering the database schema.

---

## 2. Technical Implementation & Individual Contributions

| Deliverable | File | Technical Details |
|---|---|---|
| ETL Audit Logging | `src/audit.py` | UUID4 `run_id`, UTC `start_time`/`end_time`, computed `duration`, enforced status (`success`, `partial_success`, `failed`, plus in-flight `running`), row/insert/update counters, error details, MySQL `etl_run_log` upsert, and `reports/audit_fallback_log.jsonl` fallback when MySQL is unavailable. |
| Data Reconciliation & Post-Load Validation | `src/reconciliation.py` | Checks `source_count = valid_count + rejected_count`, valid vs loaded counts, missing/extra `order_id`s, duplicate `order_id`s across source/valid/warehouse, customer/product/store FK integrity, active product flag (`Y`), total & row-level `net_sales` reconciliation (`tol=0.01`), and post-load formula/sign checks (`quantity > 0`, `unit_price > 0`, `discount >= 0`, `net_sales >= 0`, `gross_amount`, `net_sales`). |
| Quality Scorecard & Reporting | `src/reporting.py` | Computes `total_rows`, `valid_rows`, `rejected_rows`, `duplicate_rows`, `missing_mandatory_values`, `invalid_references`, `inactive_product_refs`, `valid_percentage`, and `rejected_percentage` (safe for empty DataFrames). Generates `pipeline_run_summary.csv` and runs all 10 SQL reports via a quote-aware SQL parser. |
| MySQL 8.0 SQL Reporting | `sql/reporting_queries.sql` | 10 `ONLY_FULL_GROUP_BY`-compliant queries on `NovaMart_ETL_DB`: run totals by `@selected_run_id`, daily sales, sales by store & region, sales by category, top 5 products, missing references (`sales` & `rejected_records`), duplicate `order_id`s, rejected records by reason, runs by status, and run count reconciliation comparison. |
| Full Pipeline Orchestrator | `main.py` | Integrates Member 1 (`extract.py`), Member 2 (`validate.py`, `transform.py`), Member 3 (`python/db_connection.py`, `python/load.py`), and Member 4 (`src/`) in the exact 9-step execution order with transaction rollback and failure capture. |
| Automated Test Suite | `tests/test_member4.py` | 12 unit/integration tests covering all 10 required scenarios (success, failure, duplicate batch, incremental old+new batch, missing refs, wrong `net_sales`, partial load, DB outage, audit lifecycle, report schemas + empty safety, SQL logic, and live MySQL 8.0.46 execution). |
| Generated Report Artifacts | `reports/*.csv` | `reconciliation_report.csv`, `quality_scorecard.csv`, `pipeline_run_summary.csv`, `post_load_validation.csv`. |
| Documentation & Visuals | `README.md`, `docs/` | Architecture diagram, 4 real execution screenshots, Day 04 project report, and this individual contribution report. |

---

## 3. Challenges Faced & How I Resolved Them

1. **MySQL `Unknown column 'nan'` with Pandas 3.1.1:** When passing in-memory transformed DataFrames to Member 3's `load.py`, Python `None` values were coerced back to `NaN`, causing MySQL to reject `CUST035`'s blank email. Resolved by constructing a pure `dtype=object` DataFrame in `_df_for_mysql()` inside `main.py`.
2. **Semicolon inside SQL string literal (`CONCAT_WS('; ', ...)`):** Naive `;` splitting broke Report 6 before hitting MySQL. Caught by `test_11` and fixed with a quote-aware SQL statement splitter in `src/reporting.py`.
3. **Preserving Audit Logs During Database Outages:** When MySQL is unreachable, `etl_run_log` cannot be written. Added `reports/audit_fallback_log.jsonl` so failed runs are always captured and merged into `reports/pipeline_run_summary.csv`.
4. **Test Isolation vs Live `.env`:** When failure tests (`test_02`, `test_08`) passed `connection=None` on failure paths, `src/audit.py` attempted to connect via `.env`. Resolved by threading `connection_factory` through audit and summary helpers so tests stay strictly isolated while production runs continue using Member 3's `get_connection()`.
5. **Reusing Existing Schema Without Duplication:** `etl_run_log` lacked a `duration` column. Instead of altering Member 3's table definition, duration is computed dynamically in SQL via `TIMESTAMPDIFF(MICROSECOND, start_time, end_time) / 1000000.0` and in Python via `compute_duration()`.
6. **Protecting Member 1 & 2 Artifacts During Testing:** Added `save_upstream_outputs` to `main.py` so automated test runs never overwrite committed CSV/JSON files created by Members 1 and 2.

---

## 4. Verification Highlights

- **Automated tests:** `12/12 PASSED` (`1.729s`) against live MySQL Server 8.0.46.
- **Idempotency verified live:** Run 1 inserted `35`, updated `0`; Run 2 inserted `0`, updated `35`; `0` duplicate `order_id`s.
- **Financial accuracy verified live:** Source valid `net_sales` (`62,681.00`) matches MySQL `sales` `net_sales` (`62,681.00`) with `0.00` discrepancy.
- **Security hygiene:** Credentials live solely in gitignored `.env`; zero passwords committed.

---

## 5. Team Reference Links

- Member 1 Handover: [HANDOVER_MEMBER_2.md](../HANDOVER_MEMBER_2.md)
- Member 2 Handover: [HANDOVER_MEMBER_3.md](../HANDOVER_MEMBER_3.md)
- Member 3 Handover: [HANDOVER_MEMBER_4.md](../HANDOVER_MEMBER_4.md)
- Day 04 Full Report: [DAY04_PROJECT_REPORT.md](DAY04_PROJECT_REPORT.md)
