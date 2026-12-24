"""
Member 4 - Comprehensive Test Suite (NovaMart ETL Pipeline)

Tests all 10 required scenarios using unittest + a real SQLite-backed
MySQL-protocol test harness (executing Members 1, 2, 3, and 4 code end-to-end
without fabricating results):

1. Successful pipeline execution
2. Failed pipeline execution (missing source file / invalid schema)
3. Duplicate batch processing (idempotent rerun with upsert)
4. Second batch containing old and new order IDs
5. Missing reference detection (customer, product, store)
6. Incorrect net_sales detection (header & row-level discrepancy)
7. Partial load reconciliation (partial_success status & missing order IDs)
8. Database connection failure (fallback audit log persistence)
9. Correct audit logging (running -> success / partial_success / failed, duration)
10. Correct report generation (all 4 CSVs + empty dataset safety + SQL query count)

Plus: Live MySQL 8.0 integration test that runs automatically when `.env` is configured.
"""

from __future__ import annotations

import re
import shutil
import sqlite3
import tempfile
import unittest
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pandas as pd

import main as pipeline_main
from src.audit import (
    AuditRecord,
    compute_duration,
    determine_status,
    fetch_audit_runs,
    finalize_audit_run,
    get_db_connection,
    log_failed_run,
    read_fallback_log,
    start_audit_run,
)
from src.reconciliation import (
    reconcile_pipeline_data,
    run_post_load_validation,
)
from src.reporting import (
    RUN_SUMMARY_COLUMNS,
    generate_pipeline_run_summary,
    generate_quality_scorecard,
    parse_reporting_queries,
    run_sql_reports,
)

PROJECT_ROOT = Path(__file__).resolve().parent.parent


# ---------------------------------------------------------------------------
# Lightweight SQLite-backed MySQL-compatible connection for deterministic tests
# (Translates MySQL `%s`, `VALUES(col)`, and `TIMESTAMPDIFF` into SQLite SQL)
# ---------------------------------------------------------------------------

def _translate_mysql_to_sqlite(sql: str) -> str:
    text = sql.strip()
    # Replace TIMESTAMPDIFF(MICROSECOND, start_time, end_time) / 1000000.0
    text = re.sub(
        r"TIMESTAMPDIFF\s*\(\s*MICROSECOND\s*,\s*([a-zA-Z0-9_.]+)\s*,\s*([a-zA-Z0-9_.]+)\s*\)\s*/\s*1000000\.0",
        r"CASE WHEN \2 IS NULL THEN NULL ELSE (julianday(\2) - julianday(\1)) * 86400.0 END",
        text,
        flags=re.IGNORECASE,
    )
    # Translate INSERT ... ON DUPLICATE KEY UPDATE col = VALUES(col) -> INSERT OR REPLACE
    if re.search(r"ON\s+DUPLICATE\s+KEY\s+UPDATE", text, flags=re.IGNORECASE):
        text = re.sub(
            r"^\s*INSERT\s+INTO\s+",
            "INSERT OR REPLACE INTO ",
            text,
            count=1,
            flags=re.IGNORECASE,
        )
        text = re.sub(
            r"\s+ON\s+DUPLICATE\s+KEY\s+UPDATE.*$",
            "",
            text,
            flags=re.IGNORECASE | re.DOTALL,
        )
    # Replace MySQL %s placeholders with SQLite ?
    text = text.replace("%s", "?")
    return text


class _SQLiteDictCursor:
    def __init__(self, conn: sqlite3.Connection, dictionary: bool = False, owner=None):
        self._conn = conn
        self._dictionary = dictionary
        self._owner = owner
        self._cursor = conn.cursor()
        self.description = None

    def execute(self, sql: str, params=()):
        stripped = sql.strip()
        if re.match(r"^SET\s+@selected_run_id\s*=", stripped, flags=re.IGNORECASE):
            if self._owner is not None and params:
                self._owner._selected_run_id = params[0]
            return
        translated = _translate_mysql_to_sqlite(sql)
        if self._owner is not None and "@selected_run_id" in translated:
            rid_literal = "'" + str(self._owner._selected_run_id).replace("'", "''") + "'"
            translated = translated.replace("@selected_run_id", rid_literal)
        norm_params = tuple(
            v.strftime("%Y-%m-%d %H:%M:%S.%f") if isinstance(v, datetime) else v
            for v in (params or ())
        )
        self._cursor.execute(translated, norm_params)
        self.description = self._cursor.description

    def executemany(self, sql: str, seq_of_params):
        translated = _translate_mysql_to_sqlite(sql)
        norm_seq = [
            tuple(
                v.strftime("%Y-%m-%d %H:%M:%S.%f") if isinstance(v, datetime) else v
                for v in row
            )
            for row in seq_of_params
        ]
        self._cursor.executemany(translated, norm_seq)
        self.description = self._cursor.description

    def fetchall(self):
        rows = self._cursor.fetchall()
        if not self._dictionary or not self._cursor.description:
            return rows
        cols = [d[0] for d in self._cursor.description]
        return [dict(zip(cols, row)) for row in rows]

    def fetchone(self):
        row = self._cursor.fetchone()
        if row is None:
            return None
        if not self._dictionary or not self._cursor.description:
            return row
        cols = [d[0] for d in self._cursor.description]
        return dict(zip(cols, row))

    def close(self):
        self._cursor.close()


class _FakeMySQLConnection:
    """In-memory SQLite mirror of NovaMart_ETL_DB schema & FK/CHECK constraints."""

    def __init__(self):
        self._sqlite = sqlite3.connect(":memory:")
        self._sqlite.execute("PRAGMA foreign_keys = ON;")
        self._connected = True
        self._init_schema()

    def _init_schema(self):
        self._sqlite.create_function(
            "CONCAT_WS",
            -1,
            lambda sep, *args: sep.join(str(a) for a in args if a is not None),
        )
        self._selected_run_id = ""
        self._sqlite.executescript(
            """
            CREATE TABLE customers (
                customer_id TEXT PRIMARY KEY,
                customer_name TEXT NOT NULL,
                email TEXT UNIQUE,
                city TEXT,
                registration_date TEXT
            );
            CREATE TABLE products (
                product_id TEXT PRIMARY KEY,
                product_name TEXT NOT NULL,
                category TEXT,
                standard_price REAL,
                active_flag TEXT
            );
            CREATE TABLE stores (
                store_id TEXT PRIMARY KEY,
                store_name TEXT NOT NULL,
                city TEXT,
                region TEXT
            );
            CREATE TABLE etl_run_log (
                run_id TEXT PRIMARY KEY,
                batch_name TEXT,
                start_time TEXT NOT NULL,
                end_time TEXT,
                status TEXT NOT NULL,
                source_count INTEGER DEFAULT 0,
                valid_count INTEGER DEFAULT 0,
                rejected_count INTEGER DEFAULT 0,
                loaded_count INTEGER DEFAULT 0,
                inserted_count INTEGER DEFAULT 0,
                updated_count INTEGER DEFAULT 0,
                error_details TEXT
            );
            CREATE TABLE sales (
                order_id TEXT PRIMARY KEY,
                order_date TEXT NOT NULL,
                customer_id TEXT NOT NULL REFERENCES customers(customer_id),
                product_id TEXT NOT NULL REFERENCES products(product_id),
                store_id TEXT NOT NULL REFERENCES stores(store_id),
                quantity INTEGER NOT NULL CHECK (quantity > 0),
                unit_price REAL NOT NULL CHECK (unit_price > 0),
                discount REAL NOT NULL DEFAULT 0 CHECK (discount >= 0),
                gross_amount REAL NOT NULL,
                net_sales REAL NOT NULL CHECK (net_sales >= 0),
                run_id TEXT NOT NULL REFERENCES etl_run_log(run_id)
            );
            CREATE TABLE rejected_records (
                rejection_id INTEGER PRIMARY KEY AUTOINCREMENT,
                order_id TEXT,
                order_date TEXT,
                customer_id TEXT,
                product_id TEXT,
                quantity TEXT,
                unit_price TEXT,
                discount TEXT,
                store_id TEXT,
                source_row_number INTEGER,
                rejection_reason TEXT NOT NULL,
                validated_at_utc TEXT,
                run_id TEXT NOT NULL REFERENCES etl_run_log(run_id),
                UNIQUE (run_id, source_row_number)
            );
            """
        )

    def cursor(self, dictionary: bool = False):
        return _SQLiteDictCursor(self._sqlite, dictionary=dictionary, owner=self)

    def start_transaction(self):
        pass

    def commit(self):
        self._sqlite.commit()

    def rollback(self):
        self._sqlite.rollback()

    def is_connected(self) -> bool:
        return self._connected

    def close(self):
        # Keep in-memory DB alive during inspection across test steps; flip flag only
        self._connected = False

    def reopen(self):
        self._connected = True

    def query_df(self, sql: str, params=()) -> pd.DataFrame:
        return pd.read_sql_query(sql, self._sqlite, params=params)


class TestMember4MonitoringAndReporting(unittest.TestCase):
    def setUp(self):
        self.tmp_dir = Path(tempfile.mkdtemp(prefix="novamart_m4_test_"))
        self.reports_dir = self.tmp_dir / "reports"
        self.fallback_log = self.reports_dir / "audit_fallback_log.jsonl"
        self.source_df = pd.read_csv(
            PROJECT_ROOT / "data" / "raw" / "sales_orders.csv",
            dtype=str,
            keep_default_na=False,
        )
        self.valid_df = pd.read_csv(
            PROJECT_ROOT / "valid_sales.csv",
            dtype=str,
            keep_default_na=False,
        )
        self.rejected_df = pd.read_csv(
            PROJECT_ROOT / "rejected_records.csv",
            dtype=str,
            keep_default_na=False,
        )
        self.customers_df = pd.read_csv(
            PROJECT_ROOT / "data" / "transformed" / "customers_clean.csv",
            dtype=str,
            keep_default_na=False,
        )
        self.products_df = pd.read_csv(
            PROJECT_ROOT / "data" / "transformed" / "products_clean.csv",
            dtype=str,
            keep_default_na=False,
        )
        self.stores_df = pd.read_csv(
            PROJECT_ROOT / "data" / "transformed" / "stores_clean.csv",
            dtype=str,
            keep_default_na=False,
        )

    def tearDown(self):
        shutil.rmtree(self.tmp_dir, ignore_errors=True)

    # ------------------------------------------------------------------
    # TEST 1: Successful end-to-end pipeline execution
    # ------------------------------------------------------------------
    def test_01_successful_pipeline_execution(self):
        db = _FakeMySQLConnection()
        result = pipeline_main.run_pipeline(
            save_outputs=True,
            save_upstream_outputs=False,
            connection_factory=lambda: db,
            reports_dir=self.reports_dir,
            fallback_log_path=self.fallback_log,
            verbose=False,
        )
        self.assertEqual(result["status"], "success")
        self.assertTrue(result["db_persisted"])
        self.assertTrue(result["reconciliation_summary"]["passed"])
        self.assertTrue(result["post_load_summary"]["passed"])
        self.assertEqual(result["reconciliation_summary"]["source_count"], 50)
        self.assertEqual(result["reconciliation_summary"]["valid_count"], 35)
        self.assertEqual(result["reconciliation_summary"]["rejected_count"], 15)
        self.assertEqual(result["reconciliation_summary"]["loaded_count"], 35)
        self.assertAlmostEqual(
            result["reconciliation_summary"]["warehouse_net_sales"], 62681.00, places=2
        )

    # ------------------------------------------------------------------
    # TEST 2: Failed pipeline execution (missing source file)
    # ------------------------------------------------------------------
    def test_02_failed_pipeline_missing_source(self):
        empty_src_dir = self.tmp_dir / "missing_sources"
        empty_src_dir.mkdir()
        db = _FakeMySQLConnection()
        result = pipeline_main.run_pipeline(
            source_dir_override=empty_src_dir,
            batch_name_override="batch_missing_source",
            save_outputs=True,
            save_upstream_outputs=False,
            connection_factory=lambda: db,
            reports_dir=self.reports_dir,
            fallback_log_path=self.fallback_log,
            verbose=False,
        )
        self.assertEqual(result["status"], "failed")
        self.assertTrue(result["errors"])
        self.assertIn("Extraction failed", result["errors"][0])
        # Failed run must still be captured in summary report via DB/fallback
        summary_df = pd.read_csv(self.reports_dir / "pipeline_run_summary.csv")
        self.assertEqual(len(summary_df), 1)
        self.assertEqual(summary_df.loc[0, "status"], "failed")

    # ------------------------------------------------------------------
    # TEST 3: Duplicate batch processing (idempotent rerun)
    # ------------------------------------------------------------------
    def test_03_duplicate_batch_idempotency(self):
        db = _FakeMySQLConnection()
        r1 = pipeline_main.run_pipeline(
            save_outputs=False,
            connection_factory=lambda: (db.reopen() or db),
            reports_dir=self.reports_dir,
            fallback_log_path=self.fallback_log,
            verbose=False,
        )
        self.assertEqual(r1["audit_record"]["inserted_count"], 35)
        self.assertEqual(r1["audit_record"]["updated_count"], 0)

        r2 = pipeline_main.run_pipeline(
            save_outputs=False,
            connection_factory=lambda: (db.reopen() or db),
            reports_dir=self.reports_dir,
            fallback_log_path=self.fallback_log,
            verbose=False,
        )
        self.assertEqual(r2["status"], "success")
        self.assertEqual(r2["audit_record"]["inserted_count"], 0)
        self.assertEqual(r2["audit_record"]["updated_count"], 35)
        self.assertEqual(len(db.query_df("SELECT * FROM sales")), 35)
        self.assertEqual(
            len(db.query_df("SELECT order_id, COUNT(*) c FROM sales GROUP BY order_id HAVING c > 1")),
            0,
        )

    # ------------------------------------------------------------------
    # TEST 4: Second batch containing old and new order IDs
    # ------------------------------------------------------------------
    def test_04_second_batch_old_and_new_orders(self):
        db = _FakeMySQLConnection()
        pipeline_main.run_pipeline(
            save_outputs=False,
            connection_factory=lambda: (db.reopen() or db),
            reports_dir=self.reports_dir,
            fallback_log_path=self.fallback_log,
            verbose=False,
        )

        # Prepare batch 2 directory reusing master CSVs + mix of old (ORD1001, ORD1002) and new (ORD2001, ORD2002)
        batch2_dir = self.tmp_dir / "batch2"
        batch2_dir.mkdir()
        for fname in ("customers.csv", "products.csv", "stores.csv"):
            shutil.copy2(PROJECT_ROOT / "data" / "raw" / fname, batch2_dir / fname)

        batch2_sales = pd.DataFrame(
            [
                # Old updated order IDs
                {"order_id": "ORD1001", "order_date": "2026-12-01", "customer_id": "CUST001", "product_id": "PROD001", "quantity": "3", "unit_price": "799.00", "discount": "100.00", "store_id": "STR001"},
                {"order_id": "ORD1002", "order_date": "2026-12-01", "customer_id": "CUST002", "product_id": "PROD002", "quantity": "1", "unit_price": "2499.00", "discount": "150.00", "store_id": "STR017"},
                # Brand new order IDs
                {"order_id": "ORD2001", "order_date": "2026-12-24", "customer_id": "CUST003", "product_id": "PROD006", "quantity": "2", "unit_price": "599.00", "discount": "50.00", "store_id": "STR009"},
                {"order_id": "ORD2002", "order_date": "2026-12-24", "customer_id": "CUST004", "product_id": "PROD009", "quantity": "1", "unit_price": "649.00", "discount": "0.00", "store_id": "STR020"},
            ]
        )
        batch2_sales.to_csv(batch2_dir / "sales_orders.csv", index=False)

        r2 = pipeline_main.run_pipeline(
            source_dir_override=batch2_dir,
            batch_name_override="batch_2_incremental",
            save_outputs=False,
            connection_factory=lambda: (db.reopen() or db),
            reports_dir=self.reports_dir,
            fallback_log_path=self.fallback_log,
            verbose=False,
        )
        self.assertEqual(r2["status"], "success")
        self.assertEqual(r2["audit_record"]["inserted_count"], 2)
        self.assertEqual(r2["audit_record"]["updated_count"], 2)
        self.assertEqual(len(db.query_df("SELECT * FROM sales")), 37)

    # ------------------------------------------------------------------
    # TEST 5: Missing reference detection (customer, product, store)
    # ------------------------------------------------------------------
    def test_05_missing_reference_detection(self):
        bad_loaded = self.valid_df.copy()
        bad_loaded.loc[0, "customer_id"] = "CUST_GHOST"
        bad_loaded.loc[1, "product_id"] = "PROD_GHOST"
        bad_loaded.loc[2, "store_id"] = "STR_GHOST"

        rec_df, rec_sum = reconcile_pipeline_data(
            source_df=self.source_df,
            valid_df=self.valid_df,
            rejected_df=self.rejected_df,
            loaded_df=bad_loaded,
            customers_df=self.customers_df,
            products_df=self.products_df,
            stores_df=self.stores_df,
            run_id="TEST_BAD_REF",
            save_report=False,
        )
        self.assertFalse(rec_sum["passed"])
        for check in ("customer_reference_check", "product_reference_check", "store_reference_check"):
            self.assertIn(check, rec_sum["failed_checks"])

        pl_df, pl_sum = run_post_load_validation(
            sales_df=bad_loaded,
            customers_df=self.customers_df,
            products_df=self.products_df,
            stores_df=self.stores_df,
            run_id="TEST_BAD_REF",
            save_report=False,
        )
        self.assertFalse(pl_sum["passed"])
        self.assertIn("valid_customer_references", pl_sum["failed_checks"])
        self.assertIn("valid_product_references", pl_sum["failed_checks"])
        self.assertIn("valid_store_references", pl_sum["failed_checks"])

    # ------------------------------------------------------------------
    # TEST 6: Incorrect net_sales detection
    # ------------------------------------------------------------------
    def test_06_incorrect_net_sales_detection(self):
        tampered = self.valid_df.copy()
        tampered.loc[0, "net_sales"] = "99999.0"

        _, rec_sum = reconcile_pipeline_data(
            source_df=self.source_df,
            valid_df=self.valid_df,
            rejected_df=self.rejected_df,
            loaded_df=tampered,
            customers_df=self.customers_df,
            products_df=self.products_df,
            stores_df=self.stores_df,
            run_id="TEST_BAD_SALES",
            save_report=False,
        )
        self.assertFalse(rec_sum["passed"])
        self.assertIn("net_sales_total_comparison", rec_sum["failed_checks"])
        self.assertIn("net_sales_row_level_match", rec_sum["failed_checks"])

        _, pl_sum = run_post_load_validation(
            sales_df=tampered,
            customers_df=self.customers_df,
            products_df=self.products_df,
            stores_df=self.stores_df,
            run_id="TEST_BAD_SALES",
            save_report=False,
        )
        self.assertFalse(pl_sum["passed"])
        self.assertIn("net_sales_calculation", pl_sum["failed_checks"])

    # ------------------------------------------------------------------
    # TEST 7: Partial load reconciliation
    # ------------------------------------------------------------------
    def test_07_partial_load_reconciliation(self):
        partial_loaded = self.valid_df.iloc[:-3].copy()  # Drop last 3 valid rows
        _, rec_sum = reconcile_pipeline_data(
            source_df=self.source_df,
            valid_df=self.valid_df,
            rejected_df=self.rejected_df,
            loaded_df=partial_loaded,
            customers_df=self.customers_df,
            products_df=self.products_df,
            stores_df=self.stores_df,
            run_id="TEST_PARTIAL",
            save_report=False,
        )
        self.assertFalse(rec_sum["passed"])
        self.assertIn("valid_vs_loaded_count", rec_sum["failed_checks"])
        self.assertIn("missing_records_in_warehouse", rec_sum["failed_checks"])
        self.assertEqual(len(rec_sum["missing_order_ids"]), 3)
        self.assertEqual(
            determine_status(50, 35, 15, len(partial_loaded), has_error=False, reconciliation_ok=False),
            "partial_success",
        )

    # ------------------------------------------------------------------
    # TEST 8: Database connection failure
    # ------------------------------------------------------------------
    def test_08_db_connection_failure(self):
        def _boom():
            raise ConnectionError("MySQL Server unreachable on localhost:3306")

        result = pipeline_main.run_pipeline(
            save_outputs=True,
            save_upstream_outputs=False,
            connection_factory=_boom,
            reports_dir=self.reports_dir,
            fallback_log_path=self.fallback_log,
            verbose=False,
        )
        self.assertEqual(result["status"], "failed")
        self.assertFalse(result["db_persisted"])
        self.assertTrue(any("ConnectionError" in e for e in result["errors"]))
        # Verify fallback audit log captured the failed run
        fb_rows = read_fallback_log(self.fallback_log)
        self.assertEqual(len(fb_rows), 1)
        self.assertEqual(fb_rows[0]["status"], "failed")
        self.assertEqual(fb_rows[0]["run_id"], result["run_id"])
        # Verify summary CSV still emitted with failed record
        summary_df = pd.read_csv(self.reports_dir / "pipeline_run_summary.csv")
        self.assertEqual(len(summary_df), 1)
        self.assertEqual(summary_df.loc[0, "status"], "failed")

    # ------------------------------------------------------------------
    # TEST 9: Correct audit logging lifecycle & duration
    # ------------------------------------------------------------------
    def test_09_audit_logging_lifecycle(self):
        db = _FakeMySQLConnection()
        t0 = datetime(2026, 12, 24, 10, 0, 0)
        t1 = t0 + timedelta(seconds=12, milliseconds=500)
        rec, ok = start_audit_run(
            "batch_audit_test",
            start_time=t0,
            source_count=50,
            valid_count=35,
            rejected_count=15,
            connection=db,
            fallback_path=self.fallback_log,
        )
        self.assertTrue(ok)
        self.assertEqual(rec.status, "running")

        rec, ok = finalize_audit_run(
            rec,
            status="success",
            loaded_count=35,
            inserted_count=35,
            updated_count=0,
            end_time=t1,
            connection=db,
            fallback_path=self.fallback_log,
        )
        self.assertTrue(ok)
        self.assertEqual(rec.duration, 12.5)
        self.assertEqual(compute_duration(t0, t1), 12.5)

        fail_rec, ok = log_failed_run(
            "batch_audit_fail",
            "Simulated ETL crash",
            start_time=t0 + timedelta(minutes=1),
            source_count=10,
            connection=db,
            fallback_path=self.fallback_log,
        )
        self.assertTrue(ok)
        self.assertEqual(fail_rec.status, "failed")

        runs = fetch_audit_runs(connection=db, include_fallback=False)
        self.assertEqual(len(runs), 2)
        statuses = {r["status"] for r in runs}
        self.assertEqual(statuses, {"success", "failed"})

        with self.assertRaises(ValueError):
            finalize_audit_run(rec, status="invalid_status", connection=db)

    # ------------------------------------------------------------------
    # TEST 10: Correct report generation & empty dataset safety
    # ------------------------------------------------------------------
    def test_10_report_generation_and_empty_safety(self):
        # Populate all 4 reports via successful run
        db = _FakeMySQLConnection()
        pipeline_main.run_pipeline(
            save_outputs=True,
            save_upstream_outputs=False,
            connection_factory=lambda: db,
            reports_dir=self.reports_dir,
            fallback_log_path=self.fallback_log,
            verbose=False,
        )

        expected_files = (
            "reconciliation_report.csv",
            "quality_scorecard.csv",
            "pipeline_run_summary.csv",
            "post_load_validation.csv",
        )
        for fname in expected_files:
            fpath = self.reports_dir / fname
            self.assertTrue(fpath.exists(), f"Missing report: {fpath}")
            df = pd.read_csv(fpath)
            self.assertGreater(len(df), 0, f"Empty report: {fpath}")

        # Verify pipeline_run_summary.csv exact columns
        ps = pd.read_csv(self.reports_dir / "pipeline_run_summary.csv")
        self.assertEqual(list(ps.columns), RUN_SUMMARY_COLUMNS)

        # Verify scorecard metrics & formula on real batch
        sc = pd.read_csv(self.reports_dir / "quality_scorecard.csv")
        self.assertEqual(int(sc.loc[0, "total_rows"]), 50)
        self.assertEqual(int(sc.loc[0, "valid_rows"]), 35)
        self.assertEqual(int(sc.loc[0, "rejected_rows"]), 15)
        self.assertEqual(int(sc.loc[0, "duplicate_rows"]), 2)
        self.assertEqual(int(sc.loc[0, "missing_mandatory_values"]), 2)
        self.assertEqual(int(sc.loc[0, "invalid_references"]), 3)
        self.assertEqual(int(sc.loc[0, "inactive_product_refs"]), 1)
        self.assertAlmostEqual(float(sc.loc[0, "valid_percentage"]), 70.0, places=2)
        self.assertAlmostEqual(float(sc.loc[0, "rejected_percentage"]), 30.0, places=2)

        # Verify empty dataset safety
        empty_sc, empty_rec = generate_quality_scorecard(
            pd.DataFrame(),
            pd.DataFrame(),
            pd.DataFrame(),
            run_id="EMPTY_TEST",
            save_report=False,
        )
        self.assertEqual(empty_rec["total_rows"], 0)
        self.assertEqual(empty_rec["valid_percentage"], 0.0)
        self.assertEqual(empty_rec["rejected_percentage"], 0.0)
        self.assertEqual(len(empty_sc), 1)

        # Verify empty post-load safety
        empty_pl, empty_pl_sum = run_post_load_validation(
            pd.DataFrame(),
            pd.DataFrame(),
            pd.DataFrame(),
            pd.DataFrame(),
            run_id="EMPTY_TEST",
            save_report=False,
        )
        self.assertEqual(len(empty_pl), 11)
        self.assertEqual(empty_pl_sum["warn_count"], 11)

        # Verify SQL reporting file has all 10 queries
        queries = parse_reporting_queries(PROJECT_ROOT / "sql" / "reporting_queries.sql")
        self.assertEqual(len(queries), 10)

        # Verify empty run summary generation produces exact schema
        empty_rs = generate_pipeline_run_summary(runs=[], save_report=False)
        self.assertEqual(list(empty_rs.columns), RUN_SUMMARY_COLUMNS)
        self.assertEqual(len(empty_rs), 0)

    # ------------------------------------------------------------------
    # TEST 11: Execute all 10 SQL reporting queries (SQLite schema mirror)
    # ------------------------------------------------------------------
    def test_11_all_10_sql_reporting_queries_logic(self):
        db = _FakeMySQLConnection()
        result = pipeline_main.run_pipeline(
            save_outputs=False,
            save_upstream_outputs=False,
            connection_factory=lambda: (db.reopen() or db),
            reports_dir=self.reports_dir,
            fallback_log_path=self.fallback_log,
            verbose=False,
        )
        db.reopen()
        reports = run_sql_reports(connection=db, run_id=result["run_id"])
        self.assertEqual(len(reports), 10)

        # Report 1: total orders = 35, net_sales = 62681.00
        r1 = reports["REPORT 1: Total orders and net sales for a selected run_id"]
        self.assertEqual(int(r1.loc[0, "total_orders"]), 35)
        self.assertAlmostEqual(float(r1.loc[0, "total_net_sales"]), 62681.00, places=2)

        # Report 5: top 5 products
        r5 = reports["REPORT 5: Top five products by net sales"]
        self.assertEqual(len(r5), 5)

        # Report 6: 0 missing refs in sales, 3 missing refs in rejected_records (CUST999, PROD999, STR999)
        r6 = reports["REPORT 6: Orders with missing customer, product or store references"]
        self.assertEqual(len(r6[r6["source_table"] == "sales"]), 0)
        self.assertEqual(len(r6[r6["source_table"] == "rejected_records"]), 3)

        # Report 7: 0 duplicates in sales
        r7 = reports["REPORT 7: Duplicate order_id values"]
        self.assertEqual(len(r7), 0)

        # Report 8: rejected reasons sum to 15
        r8 = reports["REPORT 8: Rejected records grouped by rejection_reason"]
        self.assertEqual(int(r8["rejected_count"].sum()), 15)

        # Report 9: 1 success run
        r9 = reports["REPORT 9: Pipeline runs grouped by status"]
        self.assertEqual(r9.loc[0, "status"], "success")
        self.assertEqual(int(r9.loc[0, "run_count"]), 1)

        # Report 10: source/valid/rejected/loaded comparison
        r10 = reports["REPORT 10: Source, valid, rejected and loaded count comparison for each run_id"]
        self.assertEqual(int(r10.loc[0, "source_count"]), 50)
        self.assertEqual(int(r10.loc[0, "valid_count"]), 35)
        self.assertEqual(int(r10.loc[0, "rejected_count"]), 15)
        self.assertEqual(int(r10.loc[0, "loaded_count"]), 35)
        self.assertEqual(int(r10.loc[0, "source_balance_diff"]), 0)
        self.assertEqual(int(r10.loc[0, "load_diff"]), 0)

    # ------------------------------------------------------------------
    # LIVE MYSQL TEST (runs only when .env is configured & reachable)
    # ------------------------------------------------------------------
    def test_12_live_mysql_reporting_queries(self):
        env_path = PROJECT_ROOT / ".env"
        if not env_path.exists():
            self.skipTest("Local .env not configured; skipping live MySQL 8.0 execution test.")
        conn = get_db_connection()
        try:
            reports = run_sql_reports(connection=conn)
            self.assertEqual(len(reports), 10)
        finally:
            conn.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
