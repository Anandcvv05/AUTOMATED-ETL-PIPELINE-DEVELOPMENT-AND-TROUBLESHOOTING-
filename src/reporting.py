"""
Member 4 - Data Quality Scorecard, Pipeline Run Summary & SQL Reporting
(NovaMart ETL Pipeline)

Generates:
1. `reports/quality_scorecard.csv`
2. `reports/pipeline_run_summary.csv`
3. `reports/post_load_validation.csv` (delegates to `src.reconciliation.run_post_load_validation`)

Also provides `run_sql_reports(...)` to parse and execute all 10 required
MySQL 8.0 reporting queries stored in `sql/reporting_queries.sql`.
"""

from __future__ import annotations

import argparse
import re
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))
DEFAULT_REPORTS_DIR = PROJECT_ROOT / "reports"
DEFAULT_SCORECARD_PATH = DEFAULT_REPORTS_DIR / "quality_scorecard.csv"
DEFAULT_RUN_SUMMARY_PATH = DEFAULT_REPORTS_DIR / "pipeline_run_summary.csv"
DEFAULT_SQL_QUERIES_PATH = PROJECT_ROOT / "sql" / "reporting_queries.sql"

MANDATORY_SALES_COLUMNS = (
    "order_id",
    "order_date",
    "customer_id",
    "product_id",
    "quantity",
    "unit_price",
    "discount",
    "store_id",
)

RUN_SUMMARY_COLUMNS = [
    "run_id",
    "start_time",
    "end_time",
    "duration",
    "status",
    "source_count",
    "valid_count",
    "rejected_count",
    "loaded_count",
    "error_details",
]


def _utc_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _norm_columns(df: pd.DataFrame | None) -> pd.DataFrame:
    if df is None:
        return pd.DataFrame()
    out = df.copy()
    out.columns = [str(c).strip().lower() for c in out.columns]
    return out


def _clean_str(value: Any) -> str:
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return ""
    return str(value).strip()


def generate_quality_scorecard(
    source_df: pd.DataFrame,
    valid_df: pd.DataFrame,
    rejected_df: pd.DataFrame,
    *,
    customers_df: pd.DataFrame | None = None,
    products_df: pd.DataFrame | None = None,
    stores_df: pd.DataFrame | None = None,
    run_id: str = "MANUAL",
    batch_name: str = "",
    save_report: bool = True,
    output_path: str | Path = DEFAULT_SCORECARD_PATH,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """
    Calculate the Member 4 Data Quality Scorecard and write `reports/quality_scorecard.csv`.

    Formula:
        valid_percentage    = (valid_rows / total_rows) * 100
        rejected_percentage = (rejected_rows / total_rows) * 100

    Handles empty datasets safely (`total_rows == 0` -> percentages `0.0`).
    """
    src = _norm_columns(source_df)
    val = _norm_columns(valid_df)
    rej = _norm_columns(rejected_df)
    cust = _norm_columns(customers_df)
    prod = _norm_columns(products_df)
    stor = _norm_columns(stores_df)

    total_rows = int(len(src))
    valid_rows = int(len(val))
    rejected_rows = int(len(rej))

    # Duplicate rows by non-blank order_id in source
    duplicate_rows = 0
    if total_rows > 0 and "order_id" in src.columns:
        oid_series = src["order_id"].map(lambda v: _clean_str(v).upper())
        non_blank = oid_series[oid_series != ""]
        duplicate_rows = int(non_blank.duplicated().sum())

    # Missing mandatory values (row count with at least one blank/null mandatory field)
    missing_mandatory_values = 0
    if total_rows > 0:
        for _, row in src.iterrows():
            has_missing = False
            for col in MANDATORY_SALES_COLUMNS:
                if col not in src.columns or not _clean_str(row.get(col)):
                    has_missing = True
                    break
            if has_missing:
                missing_mandatory_values += 1

    # Invalid references across source records (missing customer/product/store IDs)
    # Also tracks inactive_product_refs separately for transparency.
    invalid_references = 0
    inactive_product_refs = 0

    has_masters = not cust.empty and not prod.empty and not stor.empty
    if total_rows > 0 and has_masters:
        valid_customers = {
            _clean_str(v).upper()
            for v in cust.get("customer_id", pd.Series(dtype=str)).tolist()
            if _clean_str(v)
        }
        valid_stores = {
            _clean_str(v).upper()
            for v in stor.get("store_id", pd.Series(dtype=str)).tolist()
            if _clean_str(v)
        }
        product_active_map: dict[str, str] = {}
        if "product_id" in prod.columns:
            for _, prow in prod.iterrows():
                pid = _clean_str(prow.get("product_id")).upper()
                if pid:
                    product_active_map[pid] = _clean_str(prow.get("active_flag")).upper()

        for _, row in src.iterrows():
            cid = _clean_str(row.get("customer_id")).upper() if "customer_id" in src.columns else ""
            pid = _clean_str(row.get("product_id")).upper() if "product_id" in src.columns else ""
            sid = _clean_str(row.get("store_id")).upper() if "store_id" in src.columns else ""

            ref_invalid = False
            if cid and cid not in valid_customers:
                ref_invalid = True
            if pid and pid not in product_active_map:
                ref_invalid = True
            elif pid and "active_flag" in prod.columns and product_active_map[pid] != "Y":
                inactive_product_refs += 1
            if sid and sid not in valid_stores:
                ref_invalid = True
            if ref_invalid:
                invalid_references += 1
    elif not rej.empty and "rejection_reason" in rej.columns:
        # Fallback to Member 2 rejection_reason codes if master tables aren't supplied
        for reason in rej["rejection_reason"].tolist():
            text = _clean_str(reason).upper()
            if any(
                code in text
                for code in ("INVALID_CUSTOMER_REF", "INVALID_PRODUCT_REF", "INVALID_STORE_REF")
            ):
                invalid_references += 1
            if "INACTIVE_PRODUCT" in text:
                inactive_product_refs += 1

    if total_rows > 0:
        valid_percentage = round((valid_rows / total_rows) * 100, 2)
        rejected_percentage = round((rejected_rows / total_rows) * 100, 2)
    else:
        valid_percentage = 0.0
        rejected_percentage = 0.0

    record = {
        "run_id": run_id,
        "batch_name": batch_name,
        "total_rows": total_rows,
        "valid_rows": valid_rows,
        "rejected_rows": rejected_rows,
        "duplicate_rows": duplicate_rows,
        "missing_mandatory_values": missing_mandatory_values,
        "invalid_references": invalid_references,
        "inactive_product_refs": inactive_product_refs,
        "valid_percentage": valid_percentage,
        "rejected_percentage": rejected_percentage,
        "generated_at_utc": _utc_iso(),
    }
    scorecard_df = pd.DataFrame([record])

    if save_report:
        out = Path(output_path)
        out.parent.mkdir(parents=True, exist_ok=True)
        scorecard_df.to_csv(out, index=False, encoding="utf-8")

    return scorecard_df, record


def generate_pipeline_run_summary(
    runs: list[dict[str, Any]] | None = None,
    *,
    connection=None,
    connection_factory=None,
    include_fallback: bool = True,
    fallback_path: str | Path | None = None,
    save_report: bool = True,
    output_path: str | Path = DEFAULT_RUN_SUMMARY_PATH,
) -> pd.DataFrame:
    """
    Generate `reports/pipeline_run_summary.csv` with the exact required columns:
    run_id, start_time, end_time, duration, status, source_count,
    valid_count, rejected_count, loaded_count, error_details.
    """
    if runs is None:
        from src.audit import DEFAULT_FALLBACK_LOG_PATH, fetch_audit_runs

        runs = fetch_audit_runs(
            connection=connection,
            connection_factory=connection_factory,
            include_fallback=include_fallback,
            fallback_path=fallback_path or DEFAULT_FALLBACK_LOG_PATH,
        )

    formatted_rows = [
        {col: row.get(col, "") for col in RUN_SUMMARY_COLUMNS}
        for row in runs
    ]
    summary_df = pd.DataFrame(formatted_rows, columns=RUN_SUMMARY_COLUMNS)

    if save_report:
        out = Path(output_path)
        out.parent.mkdir(parents=True, exist_ok=True)
        summary_df.to_csv(out, index=False, encoding="utf-8")

    return summary_df


def _split_sql_statements(sql_block: str) -> list[str]:
    """Split a SQL block on semicolons outside single/double-quoted string literals."""
    statements: list[str] = []
    current: list[str] = []
    in_single = False
    in_double = False
    escaped = False

    for ch in sql_block:
        if escaped:
            current.append(ch)
            escaped = False
            continue
        if ch == "\\" and (in_single or in_double):
            current.append(ch)
            escaped = True
            continue
        if ch == "'" and not in_double:
            in_single = not in_single
        elif ch == '"' and not in_single:
            in_double = not in_double
        elif ch == ";" and not in_single and not in_double:
            stmt = "".join(current).strip()
            if stmt:
                statements.append(stmt)
            current = []
            continue
        current.append(ch)

    trailing = "".join(current).strip()
    if trailing:
        statements.append(trailing)
    return statements


def parse_reporting_queries(
    sql_path: str | Path = DEFAULT_SQL_QUERIES_PATH,
) -> list[tuple[str, str]]:
    """
    Parse labeled SQL reporting queries from `sql/reporting_queries.sql`.

    Expects markers formatted as:
        -- REPORT <N>: <Title>
    Returns a list of `(label, sql_statement)` tuples (SELECT statements only).
    """
    path = Path(sql_path)
    if not path.exists():
        raise FileNotFoundError(f"SQL reporting file not found: {path}")

    content = path.read_text(encoding="utf-8")
    pattern = re.compile(
        r"--\s*(REPORT\s+\d+:\s*[^\r\n]+)\s*\r?\n(.*?)(?=(?:--\s*REPORT\s+\d+:)|\Z)",
        flags=re.DOTALL | re.IGNORECASE,
    )
    queries: list[tuple[str, str]] = []
    for match in pattern.finditer(content):
        title = match.group(1).strip()
        block = match.group(2).strip()
        # Extract executable statements ignoring comment-only lines and quoted semicolons
        for stmt in _split_sql_statements(block):
            cleaned_lines = [
                line for line in stmt.splitlines() if not line.strip().startswith("--")
            ]
            cleaned = "\n".join(cleaned_lines).strip()
            if cleaned.upper().startswith(("SELECT", "WITH")):
                queries.append((title, cleaned))
    return queries


def run_sql_reports(
    connection=None,
    *,
    run_id: str | None = None,
    sql_path: str | Path = DEFAULT_SQL_QUERIES_PATH,
) -> dict[str, pd.DataFrame]:
    """
    Execute all 10 SQL reporting queries in `sql/reporting_queries.sql` against MySQL 8.0.

    Returns dict mapping report title -> DataFrame of query results.
    """
    from src.audit import get_db_connection

    queries = parse_reporting_queries(sql_path)
    own_conn = None
    active_conn = connection
    if active_conn is None:
        own_conn = get_db_connection()
        active_conn = own_conn

    results: dict[str, pd.DataFrame] = {}
    cursor = active_conn.cursor(dictionary=True)
    try:
        # Resolve @selected_run_id (use provided run_id, else latest run in etl_run_log)
        selected_run_id = run_id
        if not selected_run_id:
            cursor.execute(
                "SELECT run_id FROM etl_run_log ORDER BY start_time DESC LIMIT 1"
            )
            row = cursor.fetchone()
            selected_run_id = row["run_id"] if row else ""
        cursor.execute("SET @selected_run_id = %s", (selected_run_id,))

        for title, stmt in queries:
            cursor.execute(stmt)
            data = cursor.fetchall()
            if data:
                df = pd.DataFrame(data)
            else:
                cols = [d[0] for d in (cursor.description or [])]
                df = pd.DataFrame(columns=cols)
            results[title] = df
    finally:
        cursor.close()
        if own_conn is not None and getattr(own_conn, "is_connected", lambda: False)():
            own_conn.close()

    return results


def main() -> int:
    parser = argparse.ArgumentParser(
        description="NovaMart ETL - Member 4: Generate quality scorecard, run summary, and SQL reports."
    )
    parser.add_argument("--run-id", type=str, default="LATEST", help="Run ID to tag scorecard/reports.")
    parser.add_argument(
        "--source-csv",
        type=str,
        default=str(PROJECT_ROOT / "data" / "extracted" / "sales_orders_extracted.csv"),
    )
    parser.add_argument("--valid-csv", type=str, default=str(PROJECT_ROOT / "valid_sales.csv"))
    parser.add_argument("--rejected-csv", type=str, default=str(PROJECT_ROOT / "rejected_records.csv"))
    parser.add_argument("--run-sql", action="store_true", help="Execute all 10 SQL reports against MySQL.")
    args = parser.parse_args()

    src_df = pd.read_csv(args.source_csv, dtype=str, keep_default_na=False)
    val_df = pd.read_csv(args.valid_csv, dtype=str, keep_default_na=False)
    rej_df = pd.read_csv(args.rejected_csv, dtype=str, keep_default_na=False)

    customers_df = pd.read_csv(PROJECT_ROOT / "data" / "transformed" / "customers_clean.csv", dtype=str, keep_default_na=False)
    products_df = pd.read_csv(PROJECT_ROOT / "data" / "transformed" / "products_clean.csv", dtype=str, keep_default_na=False)
    stores_df = pd.read_csv(PROJECT_ROOT / "data" / "transformed" / "stores_clean.csv", dtype=str, keep_default_na=False)

    sc_df, _ = generate_quality_scorecard(
        src_df,
        val_df,
        rej_df,
        customers_df=customers_df,
        products_df=products_df,
        stores_df=stores_df,
        run_id=args.run_id,
    )
    print("Quality Scorecard:")
    print(sc_df.to_string(index=False))

    rs_df = generate_pipeline_run_summary()
    print(f"\nPipeline Run Summary ({len(rs_df)} row(s)):")
    if not rs_df.empty:
        print(rs_df.head(10).to_string(index=False))

    if args.run_sql:
        reports = run_sql_reports(run_id=None if args.run_id == "LATEST" else args.run_id)
        for title, df in reports.items():
            print(f"\n=== {title} ({len(df)} row(s)) ===")
            if not df.empty:
                print(df.to_string(index=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
