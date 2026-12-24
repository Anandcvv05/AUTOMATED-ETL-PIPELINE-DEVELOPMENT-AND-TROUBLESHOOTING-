"""
NovaMart Automated ETL Pipeline - End-to-End Orchestrator

Integrates all four team members' modules in the required execution order:
1. Extract data             (Member 1: extract.py)
2. Validate data            (Member 2: validate.py)
3. Transform data           (Member 2: transform.py)
4. Load data into MySQL     (Member 3: python/db_connection.py & python/load.py)
5. Record ETL audit info    (Member 4: src/audit.py -> etl_run_log)
6. Perform reconciliation   (Member 4: src/reconciliation.py -> reports/reconciliation_report.csv)
7. Generate quality score   (Member 4: src/reporting.py -> reports/quality_scorecard.csv)
8. Generate run summary     (Member 4: src/reporting.py -> reports/pipeline_run_summary.csv)
9. Post-load verification   (Member 4: src/reconciliation.py -> reports/post_load_validation.csv)
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parent
PYTHON_DIR = PROJECT_ROOT / "python"
if str(PYTHON_DIR) not in sys.path:
    sys.path.insert(0, str(PYTHON_DIR))

import extract as member1_extract
import transform as member2_transform
import validate as member2_validate
from src.audit import (
    DEFAULT_FALLBACK_LOG_PATH,
    AuditRecord,
    determine_status,
    finalize_audit_run,
    generate_run_id,
    get_db_connection,
    start_audit_run,
    utc_now_naive,
)
from src.reconciliation import (
    DEFAULT_POST_LOAD_PATH,
    DEFAULT_RECONCILIATION_PATH,
    fetch_warehouse_tables,
    reconcile_pipeline_data,
    run_post_load_validation,
)
from src.reporting import (
    DEFAULT_RUN_SUMMARY_PATH,
    DEFAULT_SCORECARD_PATH,
    generate_pipeline_run_summary,
    generate_quality_scorecard,
    run_sql_reports,
)


DEFAULT_CONFIG_PATH = PROJECT_ROOT / "config.json"


def _df_for_mysql(df: pd.DataFrame) -> pd.DataFrame:
    """Convert pandas DataFrame values to strings/None matching Member 3's load.py contract.

    Forces `dtype=object` so pandas does not coerce Python `None` back to `NaN`
    (which mysql-connector-python interpolates as bare `nan`).
    """
    if df.empty:
        return df.copy()
    records: list[dict[str, Any]] = []
    for row in df.to_dict(orient="records"):
        clean_row: dict[str, Any] = {}
        for col, v in row.items():
            if v is None or pd.isna(v):
                clean_row[col] = None
            else:
                text = str(v).strip()
                clean_row[col] = None if text == "" else text
        records.append(clean_row)
    return pd.DataFrame(records, columns=df.columns, dtype=object)


def _load_member3_functions():
    """Import Member 3's loading helpers without modifying python/load.py."""
    import load as member3_load  # type: ignore[import-not-found]

    return (
        member3_load.load_customers,
        member3_load.load_products,
        member3_load.load_stores,
        member3_load.load_sales,
        member3_load.load_rejected,
    )


def run_pipeline(
    config_path: str | Path = DEFAULT_CONFIG_PATH,
    *,
    source_dir_override: str | Path | None = None,
    batch_name_override: str | None = None,
    save_outputs: bool = True,
    save_upstream_outputs: bool | None = None,
    execute_sql_reports: bool = False,
    connection_factory=None,
    reports_dir: str | Path | None = None,
    fallback_log_path: str | Path = DEFAULT_FALLBACK_LOG_PATH,
    verbose: bool = True,
) -> dict[str, Any]:
    """
    Execute the complete 9-step NovaMart ETL pipeline.

    `connection_factory` allows dependency injection during automated tests
    (defaults to Member 3's `python/db_connection.get_connection`).
    `save_upstream_outputs` defaults to `save_outputs`; tests can pass False so
    Member 1/2 repository artifacts are never overwritten.
    """
    conn_factory = connection_factory or get_db_connection
    write_upstream = save_outputs if save_upstream_outputs is None else save_upstream_outputs
    config = member1_extract.load_config(config_path)
    batch_name = batch_name_override or config.get("batch_name", "unknown_batch")

    run_id = generate_run_id()
    start_time = utc_now_naive()

    rep_dir = Path(reports_dir) if reports_dir is not None else (PROJECT_ROOT / "reports")
    reconciliation_path = rep_dir / DEFAULT_RECONCILIATION_PATH.name
    scorecard_path = rep_dir / DEFAULT_SCORECARD_PATH.name
    run_summary_path = rep_dir / DEFAULT_RUN_SUMMARY_PATH.name
    post_load_path = rep_dir / DEFAULT_POST_LOAD_PATH.name

    audit_record = AuditRecord(
        run_id=run_id,
        batch_name=batch_name,
        start_time=start_time,
        status="running",
    )

    source_sales_df = pd.DataFrame()
    valid_sales_df = pd.DataFrame()
    rejected_df = pd.DataFrame()
    customers_clean = pd.DataFrame()
    products_clean = pd.DataFrame()
    stores_clean = pd.DataFrame()
    loaded_sales_df = pd.DataFrame()
    wh_customers_df = pd.DataFrame()
    wh_products_df = pd.DataFrame()
    wh_stores_df = pd.DataFrame()

    source_count = 0
    valid_count = 0
    rejected_count = 0
    loaded_count = 0
    inserted_count = 0
    updated_count = 0
    errors: list[str] = []
    db_persisted = False

    connection = None

    if verbose:
        print("=" * 72)
        print("NOVAMART AUTOMATED ETL PIPELINE - FULL ORCHESTRATION")
        print(f"Run ID     : {run_id}")
        print(f"Batch Name : {batch_name}")
        print("=" * 72)

    try:
        # ------------------------------------------------------------------
        # STEP 1: EXTRACT DATA (Member 1)
        # ------------------------------------------------------------------
        if verbose:
            print("[1/9] Extracting and profiling source CSV datasets...")
        extracted_dfs, _, manifest = member1_extract.extract_data(
            config_path=config_path,
            source_dir_override=source_dir_override,
            save_outputs=write_upstream,
            verbose=False,
        )
        if manifest.get("status") != "SUCCESS":
            raise RuntimeError(f"Extraction failed: {manifest.get('errors', [])}")

        source_sales_df = extracted_dfs["sales_orders"]
        source_count = int(len(source_sales_df))
        audit_record.source_count = source_count

        # ------------------------------------------------------------------
        # STEP 2: VALIDATE DATA (Member 2)
        # ------------------------------------------------------------------
        if verbose:
            print("[2/9] Validating sales records and master references...")
        valid_raw_df, rejected_df, val_metrics = member2_validate.validate_sales_data(
            sales_df=source_sales_df,
            customers_df=extracted_dfs["customers"],
            products_df=extracted_dfs["products"],
            stores_df=extracted_dfs["stores"],
        )
        valid_count = int(len(valid_raw_df))
        rejected_count = int(len(rejected_df))
        audit_record.valid_count = valid_count
        audit_record.rejected_count = rejected_count

        max_rejection_pct = float(
            config.get("validation_thresholds", {}).get("max_rejection_rate_pct", 35.0)
        )
        if val_metrics["rejection_rate_pct"] > max_rejection_pct:
            raise RuntimeError(
                f"Rejection rate {val_metrics['rejection_rate_pct']}% exceeded "
                f"configured threshold {max_rejection_pct}%."
            )

        # ------------------------------------------------------------------
        # STEP 3: TRANSFORM DATA (Member 2)
        # ------------------------------------------------------------------
        if verbose:
            print("[3/9] Transforming sales and master datasets...")
        valid_sales_df = member2_transform.transform_sales(valid_raw_df)
        customers_clean = member2_transform.transform_customers(extracted_dfs["customers"])
        products_clean = member2_transform.transform_products(extracted_dfs["products"])
        stores_clean = member2_transform.transform_stores(extracted_dfs["stores"])

        if write_upstream:
            transformed_dir = PROJECT_ROOT / "data" / "transformed"
            transformed_dir.mkdir(parents=True, exist_ok=True)
            valid_sales_df.to_csv(PROJECT_ROOT / "valid_sales.csv", index=False, encoding="utf-8")
            rejected_df.to_csv(PROJECT_ROOT / "rejected_records.csv", index=False, encoding="utf-8")
            customers_clean.to_csv(transformed_dir / "customers_clean.csv", index=False, encoding="utf-8")
            products_clean.to_csv(transformed_dir / "products_clean.csv", index=False, encoding="utf-8")
            stores_clean.to_csv(transformed_dir / "stores_clean.csv", index=False, encoding="utf-8")

            summary_payload = {
                "run_id": run_id,
                "pipeline_name": config.get("pipeline_name"),
                "batch_name": batch_name,
                "stage": "validate_and_transform",
                "status": "SUCCESS",
                "max_rejection_rate_pct": max_rejection_pct,
                "threshold_exceeded": False,
                **val_metrics,
                "total_gross_amount": round(float(valid_sales_df["gross_amount"].sum()), 2) if not valid_sales_df.empty else 0.0,
                "total_discount": round(float(valid_sales_df["discount"].sum()), 2) if not valid_sales_df.empty else 0.0,
                "total_net_sales": round(float(valid_sales_df["net_sales"].sum()), 2) if not valid_sales_df.empty else 0.0,
                "master_row_counts": {
                    "customers": int(len(customers_clean)),
                    "products": int(len(products_clean)),
                    "stores": int(len(stores_clean)),
                },
            }
            with (transformed_dir / "validation_summary.json").open("w", encoding="utf-8") as fh:
                json.dump(summary_payload, fh, indent=2)

        # ------------------------------------------------------------------
        # STEP 4: LOAD DATA INTO MYSQL (Member 3)
        # ------------------------------------------------------------------
        if verbose:
            print("[4/9] Loading cleaned data into MySQL (NovaMart_ETL_DB)...")
        (
            load_customers,
            load_products,
            load_stores,
            load_sales,
            load_rejected,
        ) = _load_member3_functions()

        connection = conn_factory()

        # Pre-register running row in etl_run_log so FK constraints on sales & rejected_records pass
        audit_record, _ = start_audit_run(
            batch_name=batch_name,
            run_id=run_id,
            start_time=start_time,
            source_count=source_count,
            valid_count=valid_count,
            rejected_count=rejected_count,
            connection=connection,
            fallback_path=fallback_log_path,
        )

        connection.start_transaction()
        cursor = connection.cursor()
        try:
            load_customers(cursor, _df_for_mysql(customers_clean))
            load_products(cursor, _df_for_mysql(products_clean))
            load_stores(cursor, _df_for_mysql(stores_clean))
            inserted_count, updated_count = load_sales(
                cursor, _df_for_mysql(valid_sales_df), run_id
            )
            load_rejected(cursor, _df_for_mysql(rejected_df), run_id)
            connection.commit()
        except Exception:
            connection.rollback()
            raise
        finally:
            cursor.close()

        loaded_count = inserted_count + updated_count

        # Fetch loaded warehouse tables for reconciliation & post-load validation
        wh_tables = fetch_warehouse_tables(connection=connection, run_id=run_id)
        loaded_sales_df = wh_tables["sales"]
        wh_customers_df = wh_tables["customers"]
        wh_products_df = wh_tables["products"]
        wh_stores_df = wh_tables["stores"]
        # Use actual persisted count from warehouse for accuracy
        loaded_count = int(len(loaded_sales_df))

    except Exception as exc:
        errors.append(f"{type(exc).__name__}: {exc}")
        if verbose:
            print(f"  ! Pipeline error: {errors[-1]}")

    # ------------------------------------------------------------------
    # STEP 5: RECORD ETL AUDIT INFORMATION (Member 4)
    # ------------------------------------------------------------------
    if verbose:
        print("[5/9] Recording ETL audit log...")

    # Pre-run reconciliation in memory (if we didn't fail earlier) determines partial_success accurately
    prelim_reconcile_ok = True
    rec_df = pd.DataFrame()
    rec_summary: dict[str, Any] = {}
    if not errors:
        rec_df, rec_summary = reconcile_pipeline_data(
            source_df=source_sales_df,
            valid_df=valid_sales_df,
            rejected_df=rejected_df,
            loaded_df=loaded_sales_df,
            customers_df=wh_customers_df if not wh_customers_df.empty else customers_clean,
            products_df=wh_products_df if not wh_products_df.empty else products_clean,
            stores_df=wh_stores_df if not wh_stores_df.empty else stores_clean,
            run_id=run_id,
            save_report=False,
        )
        prelim_reconcile_ok = bool(rec_summary.get("passed", False))
        if not prelim_reconcile_ok:
            errors.append(
                f"Reconciliation failed checks: {rec_summary.get('failed_checks', [])}"
            )

    final_status = determine_status(
        source_count=source_count,
        valid_count=valid_count,
        rejected_count=rejected_count,
        loaded_count=loaded_count,
        has_error=any(not e.startswith("Reconciliation failed") for e in errors),
        reconciliation_ok=prelim_reconcile_ok,
    )

    audit_record, db_persisted = finalize_audit_run(
        audit_record,
        status=final_status,
        source_count=source_count,
        valid_count=valid_count,
        rejected_count=rejected_count,
        loaded_count=loaded_count,
        inserted_count=inserted_count,
        updated_count=updated_count,
        error_details="; ".join(errors) if errors else None,
        connection=connection if (connection is not None and getattr(connection, "is_connected", lambda: False)()) else None,
        connection_factory=conn_factory,
        fallback_path=fallback_log_path,
    )

    # ------------------------------------------------------------------
    # STEP 6: PERFORM RECONCILIATION REPORT (Member 4)
    # ------------------------------------------------------------------
    if verbose:
        print("[6/9] Generating reconciliation report...")
    rec_df, rec_summary = reconcile_pipeline_data(
        source_df=source_sales_df,
        valid_df=valid_sales_df,
        rejected_df=rejected_df,
        loaded_df=loaded_sales_df,
        customers_df=wh_customers_df if not wh_customers_df.empty else customers_clean,
        products_df=wh_products_df if not wh_products_df.empty else products_clean,
        stores_df=wh_stores_df if not wh_stores_df.empty else stores_clean,
        run_id=run_id,
        save_report=save_outputs,
        output_path=reconciliation_path,
    )

    # ------------------------------------------------------------------
    # STEP 7: GENERATE DATA QUALITY SCORECARD (Member 4)
    # ------------------------------------------------------------------
    if verbose:
        print("[7/9] Generating data quality scorecard...")
    scorecard_df, scorecard_summary = generate_quality_scorecard(
        source_df=source_sales_df,
        valid_df=valid_sales_df,
        rejected_df=rejected_df,
        customers_df=customers_clean,
        products_df=products_clean,
        stores_df=stores_clean,
        run_id=run_id,
        batch_name=batch_name,
        save_report=save_outputs,
        output_path=scorecard_path,
    )

    # ------------------------------------------------------------------
    # STEP 8: GENERATE PIPELINE RUN SUMMARY (Member 4)
    # ------------------------------------------------------------------
    if verbose:
        print("[8/9] Generating pipeline run summary...")
    summary_df = generate_pipeline_run_summary(
        connection=connection if (connection is not None and getattr(connection, "is_connected", lambda: False)()) else None,
        connection_factory=conn_factory,
        include_fallback=True,
        fallback_path=fallback_log_path,
        save_report=save_outputs,
        output_path=run_summary_path,
    )

    # ------------------------------------------------------------------
    # STEP 9: POST-LOAD VERIFICATION (Member 4)
    # ------------------------------------------------------------------
    if verbose:
        print("[9/9] Performing post-load validation...")
    post_load_df, post_load_summary = run_post_load_validation(
        sales_df=loaded_sales_df,
        customers_df=wh_customers_df if not wh_customers_df.empty else customers_clean,
        products_df=wh_products_df if not wh_products_df.empty else products_clean,
        stores_df=wh_stores_df if not wh_stores_df.empty else stores_clean,
        run_id=run_id,
        save_report=save_outputs,
        output_path=post_load_path,
    )

    sql_report_results: dict[str, pd.DataFrame] = {}
    if execute_sql_reports and connection is not None and getattr(connection, "is_connected", lambda: False)():
        if verbose:
            print("Executing 10 MySQL reporting queries (sql/reporting_queries.sql)...")
        sql_report_results = run_sql_reports(connection=connection, run_id=run_id)

    if connection is not None and getattr(connection, "is_connected", lambda: False)():
        connection.close()

    if verbose:
        print("-" * 72)
        print(f"FINAL STATUS        : {audit_record.status.upper()}")
        print(f"AUDIT LOGGED TO DB  : {db_persisted}")
        print(f"DURATION (s)        : {audit_record.duration}")
        print(
            f"COUNTS              : source={source_count}, valid={valid_count}, "
            f"rejected={rejected_count}, loaded={loaded_count} "
            f"(ins={inserted_count}, upd={updated_count})"
        )
        pl_label = (
            "FAIL"
            if not post_load_summary.get("passed")
            else ("WARN (no rows loaded)" if post_load_summary.get("records_checked", 0) == 0 else "PASS")
        )
        print(f"RECONCILIATION      : {'PASS' if rec_summary.get('passed') else 'FAIL'}")
        print(f"POST-LOAD CHECK     : {pl_label}")
        if errors:
            print("ERROR DETAILS:")
            for err in errors:
                print(f"  ! {err}")
        if save_outputs:
            print(f"REPORTS SAVED IN    : {rep_dir.resolve()}")
        print("=" * 72)

    return {
        "run_id": run_id,
        "batch_name": batch_name,
        "status": audit_record.status,
        "db_persisted": db_persisted,
        "audit_record": audit_record.to_dict(),
        "reconciliation_summary": rec_summary,
        "scorecard_summary": scorecard_summary,
        "post_load_summary": post_load_summary,
        "run_summary_rows": int(len(summary_df)),
        "sql_reports_executed": len(sql_report_results),
        "errors": errors,
    }


def main() -> int:
    parser = argparse.ArgumentParser(
        description="NovaMart ETL - Full automated end-to-end pipeline (Members 1-4)."
    )
    parser.add_argument(
        "--config",
        type=str,
        default=str(DEFAULT_CONFIG_PATH),
        help="Path to JSON configuration file (default: config.json).",
    )
    parser.add_argument(
        "--source-dir",
        type=str,
        default=None,
        help="Optional override directory for source CSV files (e.g., second batch).",
    )
    parser.add_argument(
        "--batch-name",
        type=str,
        default=None,
        help="Optional override batch name recorded in etl_run_log.",
    )
    parser.add_argument(
        "--run-reports",
        action="store_true",
        help="Also execute all 10 SQL reporting queries from sql/reporting_queries.sql.",
    )
    parser.add_argument(
        "--no-save",
        action="store_true",
        help="Skip writing CSV/JSON output artifacts.",
    )
    args = parser.parse_args()

    result = run_pipeline(
        config_path=args.config,
        source_dir_override=args.source_dir,
        batch_name_override=args.batch_name,
        save_outputs=not args.no_save,
        execute_sql_reports=args.run_reports,
        verbose=True,
    )
    return 0 if result["status"] == "success" else 1


if __name__ == "__main__":
    sys.exit(main())
