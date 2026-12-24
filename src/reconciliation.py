"""
Member 4 - Data Reconciliation & Post-Load Validation (NovaMart ETL Pipeline)

Provides:
1. `reconcile_pipeline_data(...)`:
   - Compares source vs valid vs rejected vs loaded records.
   - Verifies `source_count == valid_count + rejected_count`.
   - Verifies `valid_count == loaded_count` and identifies missing/extra order IDs.
   - Detects duplicate `order_id` values across source, valid, and warehouse layers.
   - Checks customer, product (including active_flag), and store references.
   - Compares source `net_sales` (from valid records) against MySQL warehouse `net_sales`,
     including row-level mismatch detection for incorrect sales totals.
   - Writes `reports/reconciliation_report.csv`.

2. `run_post_load_validation(...)`:
   - Validates loaded warehouse data (`sales` joined/checked against `customers`,
     `products`, and `stores`):
       * No duplicate `order_id` values
       * Valid customer, product, and store references
       * Active product references
       * `quantity > 0`, `unit_price > 0`, `discount >= 0`, `net_sales >= 0`
       * `gross_amount == round(quantity * unit_price, 2)`
       * `net_sales == round(gross_amount - discount, 2)`
   - Writes `reports/post_load_validation.csv`.
"""

from __future__ import annotations

import argparse
import sys
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from pathlib import Path
from typing import Any

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_REPORTS_DIR = PROJECT_ROOT / "reports"
DEFAULT_RECONCILIATION_PATH = DEFAULT_REPORTS_DIR / "reconciliation_report.csv"
DEFAULT_POST_LOAD_PATH = DEFAULT_REPORTS_DIR / "post_load_validation.csv"

AMOUNT_TOLERANCE = Decimal("0.01")


def _utc_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _norm_str(value: Any) -> str:
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return ""
    return str(value).strip()


def _norm_id(value: Any) -> str:
    return _norm_str(value).upper()


def _to_decimal(value: Any) -> Decimal | None:
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return None
    text = str(value).strip()
    if not text:
        return None
    try:
        dec = Decimal(text)
        return dec if dec.is_finite() else None
    except (InvalidOperation, ValueError):
        return None


def _round2(value: Decimal) -> Decimal:
    return value.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def _norm_columns(df: pd.DataFrame | None) -> pd.DataFrame:
    if df is None:
        return pd.DataFrame()
    out = df.copy()
    out.columns = [str(c).strip().lower() for c in out.columns]
    return out


def _sample_list(values: list[str] | set[str], limit: int = 5) -> str:
    items = sorted({str(v) for v in values if str(v)})
    if not items:
        return ""
    shown = items[:limit]
    suffix = f" (+{len(items) - limit} more)" if len(items) > limit else ""
    return ", ".join(shown) + suffix


def _get_db_connection():
    py_dir = str(PROJECT_ROOT / "python")
    if py_dir not in sys.path:
        sys.path.insert(0, py_dir)
    from db_connection import get_connection  # type: ignore[import-not-found]

    return get_connection()


def fetch_warehouse_tables(
    connection=None,
    *,
    run_id: str | None = None,
) -> dict[str, pd.DataFrame]:
    """
    Read `sales`, `customers`, `products`, and `stores` tables from MySQL.

    When `run_id` is provided, `sales` is filtered to that run_id while master
    tables are loaded in full.
    """
    own_conn = None
    active_conn = connection
    if active_conn is None:
        own_conn = _get_db_connection()
        active_conn = own_conn

    def _query_df(sql: str, params: tuple[Any, ...] | None = None) -> pd.DataFrame:
        cursor = active_conn.cursor(dictionary=True)
        try:
            cursor.execute(sql, params or ())
            data = cursor.fetchall()
            if not data:
                cols = [desc[0] for desc in (cursor.description or [])]
                return pd.DataFrame(columns=cols)
            return pd.DataFrame(data)
        finally:
            cursor.close()

    try:
        if run_id:
            sales_df = _query_df("SELECT * FROM sales WHERE run_id = %s", (run_id,))
        else:
            sales_df = _query_df("SELECT * FROM sales")
        customers_df = _query_df("SELECT * FROM customers")
        products_df = _query_df("SELECT * FROM products")
        stores_df = _query_df("SELECT * FROM stores")
        return {
            "sales": sales_df,
            "customers": customers_df,
            "products": products_df,
            "stores": stores_df,
        }
    finally:
        if own_conn is not None and getattr(own_conn, "is_connected", lambda: False)():
            own_conn.close()


def _sum_decimal_column(df: pd.DataFrame, col: str) -> Decimal:
    if df.empty or col not in df.columns:
        return Decimal("0.00")
    total = Decimal("0.00")
    for val in df[col].tolist():
        dec = _to_decimal(val)
        if dec is not None:
            total += dec
    return _round2(total)


def reconcile_pipeline_data(
    source_df: pd.DataFrame,
    valid_df: pd.DataFrame,
    rejected_df: pd.DataFrame,
    loaded_df: pd.DataFrame,
    *,
    customers_df: pd.DataFrame | None = None,
    products_df: pd.DataFrame | None = None,
    stores_df: pd.DataFrame | None = None,
    run_id: str = "MANUAL",
    amount_tolerance: Decimal = AMOUNT_TOLERANCE,
    save_report: bool = True,
    output_path: str | Path = DEFAULT_RECONCILIATION_PATH,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """
    Execute complete Member 4 reconciliation checks across source, valid, rejected,
    and loaded MySQL warehouse records.

    Returns:
        report_df: DataFrame saved to `reports/reconciliation_report.csv`
        summary: dict containing `passed`, `failed_checks`, `discrepancies`, and counts
    """
    checked_at = _utc_iso()
    src = _norm_columns(source_df)
    val = _norm_columns(valid_df)
    rej = _norm_columns(rejected_df)
    lod = _norm_columns(loaded_df)
    cust = _norm_columns(customers_df)
    prod = _norm_columns(products_df)
    stor = _norm_columns(stores_df)

    source_count = int(len(src))
    valid_count = int(len(val))
    rejected_count = int(len(rej))
    loaded_count = int(len(lod))

    checks: list[dict[str, Any]] = []

    def add_check(
        check_name: str,
        category: str,
        source_value: Any,
        target_value: Any,
        discrepancy: Any,
        status: str,
        explanation: str,
    ) -> None:
        checks.append(
            {
                "run_id": run_id,
                "check_name": check_name,
                "category": category,
                "source_value": source_value,
                "target_value": target_value,
                "discrepancy": discrepancy,
                "status": status,
                "explanation": explanation,
                "checked_at_utc": checked_at,
            }
        )

    # 1. Source vs Valid + Rejected row count identity
    partition_total = valid_count + rejected_count
    count_diff = source_count - partition_total
    add_check(
        "source_vs_valid_plus_rejected",
        "row_count",
        source_count,
        partition_total,
        count_diff,
        "PASS" if count_diff == 0 else "FAIL",
        (
            f"Balanced: source ({source_count}) = valid ({valid_count}) + rejected ({rejected_count})."
            if count_diff == 0
            else (
                f"Row count mismatch: source has {source_count} rows, but "
                f"valid ({valid_count}) + rejected ({rejected_count}) = {partition_total} "
                f"(difference={count_diff})."
            )
        ),
    )

    # 2. Valid vs Rejected order_id overlap (informational when caused by duplicate order_ids)
    val_ids = [_norm_id(x) for x in val["order_id"].tolist()] if "order_id" in val.columns else []
    rej_ids = [_norm_id(x) for x in rej["order_id"].tolist()] if "order_id" in rej.columns else []
    lod_ids = [_norm_id(x) for x in lod["order_id"].tolist()] if "order_id" in lod.columns else []
    src_ids = [_norm_id(x) for x in src["order_id"].tolist()] if "order_id" in src.columns else []

    val_id_set = {x for x in val_ids if x}
    rej_id_set = {x for x in rej_ids if x}
    lod_id_set = {x for x in lod_ids if x}

    overlap_ids = val_id_set & rej_id_set
    if overlap_ids:
        non_dup_overlap: set[str] = set()
        if "rejection_reason" in rej.columns and "order_id" in rej.columns:
            for _, row in rej.iterrows():
                oid = _norm_id(row.get("order_id"))
                reason = _norm_str(row.get("rejection_reason")).upper()
                if oid in overlap_ids and "DUPLICATE_ORDER_ID" not in reason:
                    non_dup_overlap.add(oid)
        else:
            non_dup_overlap = set(overlap_ids)

        if non_dup_overlap:
            add_check(
                "valid_vs_rejected_overlap",
                "record_integrity",
                len(val_id_set),
                len(rej_id_set),
                len(non_dup_overlap),
                "FAIL",
                f"Order IDs appear in both valid and rejected for non-duplicate reasons: {_sample_list(non_dup_overlap)}.",
            )
        else:
            add_check(
                "valid_vs_rejected_overlap",
                "record_integrity",
                len(val_id_set),
                len(rej_id_set),
                len(overlap_ids),
                "WARN",
                (
                    f"{len(overlap_ids)} order ID(s) kept once in valid and duplicate occurrence(s) "
                    f"logged in rejected: {_sample_list(overlap_ids)}."
                ),
            )
    else:
        add_check(
            "valid_vs_rejected_overlap",
            "record_integrity",
            len(val_id_set),
            len(rej_id_set),
            0,
            "PASS",
            "No overlapping order IDs between valid and rejected datasets.",
        )

    # 3. Valid vs Loaded row count
    load_diff = valid_count - loaded_count
    add_check(
        "valid_vs_loaded_count",
        "row_count",
        valid_count,
        loaded_count,
        load_diff,
        "PASS" if load_diff == 0 else "FAIL",
        (
            f"All {valid_count} valid record(s) are loaded into warehouse sales."
            if load_diff == 0
            else (
                f"Partial/mismatched load detected: valid={valid_count}, loaded={loaded_count} "
                f"(difference={load_diff})."
            )
        ),
    )

    # 4. Missing records in warehouse (valid - loaded)
    missing_in_wh = val_id_set - lod_id_set
    add_check(
        "missing_records_in_warehouse",
        "completeness",
        len(val_id_set),
        len(lod_id_set),
        len(missing_in_wh),
        "PASS" if not missing_in_wh else "FAIL",
        (
            "Zero valid order IDs missing from MySQL sales table."
            if not missing_in_wh
            else f"{len(missing_in_wh)} valid order ID(s) missing from warehouse: {_sample_list(missing_in_wh)}."
        ),
    )

    # 5. Extra records in warehouse (loaded - valid)
    extra_in_wh = lod_id_set - val_id_set
    add_check(
        "extra_records_in_warehouse",
        "completeness",
        len(val_id_set),
        len(lod_id_set),
        len(extra_in_wh),
        "PASS" if not extra_in_wh else "WARN",
        (
            "No unexpected extra order IDs found in warehouse scope."
            if not extra_in_wh
            else (
                f"{len(extra_in_wh)} order ID(s) exist in warehouse outside current valid batch "
                f"(possible prior batch or manual insert): {_sample_list(extra_in_wh)}."
            )
        ),
    )

    # 6. Duplicate order_ids in source, valid, and warehouse
    src_non_blank = pd.Series([x for x in src_ids if x], dtype=str)
    src_dup_ids = set(src_non_blank[src_non_blank.duplicated(keep=False)].tolist())
    src_dup_extra_count = int(src_non_blank.duplicated().sum())
    add_check(
        "duplicate_order_ids_source",
        "duplicates",
        source_count,
        src_dup_extra_count,
        src_dup_extra_count,
        "PASS" if src_dup_extra_count == 0 else "WARN",
        (
            "No duplicate order_id values in source dataset."
            if src_dup_extra_count == 0
            else (
                f"{src_dup_extra_count} duplicate source row(s) found for order_id(s): "
                f"{_sample_list(src_dup_ids)}."
            )
        ),
    )

    val_non_blank = pd.Series([x for x in val_ids if x], dtype=str)
    val_dup_ids = set(val_non_blank[val_non_blank.duplicated(keep=False)].tolist())
    val_dup_extra_count = int(val_non_blank.duplicated().sum())
    add_check(
        "duplicate_order_ids_valid",
        "duplicates",
        valid_count,
        val_dup_extra_count,
        val_dup_extra_count,
        "PASS" if val_dup_extra_count == 0 else "FAIL",
        (
            "No duplicate order_id values in valid dataset."
            if val_dup_extra_count == 0
            else f"{val_dup_extra_count} duplicate order_id row(s) leaked into valid data: {_sample_list(val_dup_ids)}."
        ),
    )

    lod_non_blank = pd.Series([x for x in lod_ids if x], dtype=str)
    lod_dup_ids = set(lod_non_blank[lod_non_blank.duplicated(keep=False)].tolist())
    lod_dup_extra_count = int(lod_non_blank.duplicated().sum())
    add_check(
        "duplicate_order_ids_warehouse",
        "duplicates",
        loaded_count,
        lod_dup_extra_count,
        lod_dup_extra_count,
        "PASS" if lod_dup_extra_count == 0 else "FAIL",
        (
            "No duplicate order_id values in MySQL sales warehouse table."
            if lod_dup_extra_count == 0
            else f"{lod_dup_extra_count} duplicate order_id row(s) detected in warehouse: {_sample_list(lod_dup_ids)}."
        ),
    )

    # 7. Referential integrity checks (customer, product, store)
    def _check_reference(
        check_name: str,
        fk_col: str,
        master_df: pd.DataFrame,
        pk_col: str,
        label: str,
        check_active: bool = False,
    ) -> None:
        if master_df.empty or pk_col not in master_df.columns:
            add_check(
                check_name,
                "referential_integrity",
                len(val),
                "N/A",
                0,
                "WARN",
                f"{label} master dataset not provided; skipped reference check.",
            )
            return

        valid_keys = {
            _norm_id(v) for v in master_df[pk_col].tolist() if _norm_id(v)
        }
        target_df = lod if not lod.empty else val
        target_label = "warehouse" if not lod.empty else "valid"

        if fk_col not in target_df.columns:
            add_check(
                check_name,
                "referential_integrity",
                len(target_df),
                len(valid_keys),
                len(target_df),
                "FAIL",
                f"Column '{fk_col}' missing from {target_label} sales dataset.",
            )
            return

        missing_refs = {
            _norm_id(v)
            for v in target_df[fk_col].tolist()
            if not _norm_id(v) or _norm_id(v) not in valid_keys
        }
        # Represent blank keys cleanly
        missing_display = {r if r else "<BLANK>" for r in missing_refs}
        missing_row_count = int(
            sum(
                1
                for v in target_df[fk_col].tolist()
                if not _norm_id(v) or _norm_id(v) not in valid_keys
            )
        )
        add_check(
            check_name,
            "referential_integrity",
            len(target_df),
            len(target_df) - missing_row_count,
            missing_row_count,
            "PASS" if missing_row_count == 0 else "FAIL",
            (
                f"All {len(target_df)} {target_label} row(s) have valid {label} references."
                if missing_row_count == 0
                else (
                    f"{missing_row_count} {target_label} row(s) have missing/invalid {label} "
                    f"references: {_sample_list(missing_display)}."
                )
            ),
        )

        if check_active and "active_flag" in master_df.columns:
            inactive_ids = {
                _norm_id(r[pk_col])
                for _, r in master_df.iterrows()
                if _norm_id(r.get("active_flag")) != "Y"
            }
            inactive_hits = [
                _norm_id(v) for v in target_df[fk_col].tolist() if _norm_id(v) in inactive_ids
            ]
            add_check(
                "product_active_flag_check",
                "referential_integrity",
                len(target_df),
                len(target_df) - len(inactive_hits),
                len(inactive_hits),
                "PASS" if not inactive_hits else "FAIL",
                (
                    f"All {target_label} sales reference active products (active_flag='Y')."
                    if not inactive_hits
                    else f"{len(inactive_hits)} {target_label} row(s) reference inactive product(s): {_sample_list(inactive_hits)}."
                ),
            )

    _check_reference("customer_reference_check", "customer_id", cust, "customer_id", "customer")
    _check_reference(
        "product_reference_check", "product_id", prod, "product_id", "product", check_active=True
    )
    _check_reference("store_reference_check", "store_id", stor, "store_id", "store")

    # 8. Financial reconciliation: Source (valid) net_sales vs Warehouse net_sales
    source_net_sales = _sum_decimal_column(val, "net_sales")
    warehouse_net_sales = _sum_decimal_column(lod, "net_sales")
    sales_diff = _round2(source_net_sales - warehouse_net_sales)
    sales_ok = abs(sales_diff) <= amount_tolerance
    add_check(
        "net_sales_total_comparison",
        "financial",
        f"{source_net_sales:.2f}",
        f"{warehouse_net_sales:.2f}",
        f"{sales_diff:.2f}",
        "PASS" if sales_ok else "FAIL",
        (
            f"net_sales reconciled: valid={source_net_sales:.2f}, warehouse={warehouse_net_sales:.2f}."
            if sales_ok
            else (
                f"net_sales discrepancy detected! Expected valid={source_net_sales:.2f}, "
                f"warehouse={warehouse_net_sales:.2f}, difference={sales_diff:.2f}."
            )
        ),
    )

    # 9. Row-level net_sales comparison (pinpoints exact mismatched orders)
    row_mismatches: list[str] = []
    if (
        not val.empty
        and not lod.empty
        and {"order_id", "net_sales"}.issubset(val.columns)
        and {"order_id", "net_sales"}.issubset(lod.columns)
    ):
        val_map = {
            _norm_id(r["order_id"]): _to_decimal(r["net_sales"])
            for _, r in val.iterrows()
            if _norm_id(r["order_id"])
        }
        lod_map = {
            _norm_id(r["order_id"]): _to_decimal(r["net_sales"])
            for _, r in lod.iterrows()
            if _norm_id(r["order_id"])
        }
        for oid in sorted(set(val_map) & set(lod_map)):
            v_amt = val_map[oid]
            w_amt = lod_map[oid]
            if v_amt is None or w_amt is None or abs(v_amt - w_amt) > amount_tolerance:
                row_mismatches.append(f"{oid}(src={v_amt},wh={w_amt})")

    add_check(
        "net_sales_row_level_match",
        "financial",
        len(val_id_set & lod_id_set),
        len(val_id_set & lod_id_set) - len(row_mismatches),
        len(row_mismatches),
        "PASS" if not row_mismatches else "FAIL",
        (
            "All matched order IDs have identical net_sales between source and warehouse."
            if not row_mismatches
            else f"{len(row_mismatches)} order(s) have net_sales mismatch: {_sample_list(row_mismatches)}."
        ),
    )

    report_df = pd.DataFrame(checks)
    if save_report:
        out = Path(output_path)
        out.parent.mkdir(parents=True, exist_ok=True)
        report_df.to_csv(out, index=False, encoding="utf-8")

    failed_checks = report_df[report_df["status"] == "FAIL"]["check_name"].tolist()
    warn_checks = report_df[report_df["status"] == "WARN"]["check_name"].tolist()
    summary: dict[str, Any] = {
        "run_id": run_id,
        "passed": len(failed_checks) == 0,
        "total_checks": int(len(report_df)),
        "passed_count": int((report_df["status"] == "PASS").sum()),
        "warn_count": int(len(warn_checks)),
        "failed_count": int(len(failed_checks)),
        "failed_checks": failed_checks,
        "warn_checks": warn_checks,
        "source_count": source_count,
        "valid_count": valid_count,
        "rejected_count": rejected_count,
        "loaded_count": loaded_count,
        "source_net_sales": float(source_net_sales),
        "warehouse_net_sales": float(warehouse_net_sales),
        "net_sales_discrepancy": float(sales_diff),
        "missing_order_ids": sorted(missing_in_wh),
        "extra_order_ids": sorted(extra_in_wh),
        "duplicate_source_order_ids": sorted(src_dup_ids),
    }
    return report_df, summary


def run_post_load_validation(
    sales_df: pd.DataFrame,
    customers_df: pd.DataFrame,
    products_df: pd.DataFrame,
    stores_df: pd.DataFrame,
    *,
    run_id: str = "MANUAL",
    amount_tolerance: Decimal = AMOUNT_TOLERANCE,
    save_report: bool = True,
    output_path: str | Path = DEFAULT_POST_LOAD_PATH,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """
    Validate warehouse `sales` table integrity after loading.

    Checks:
    - No duplicate order IDs
    - Valid customer references
    - Valid product references (+ active_flag='Y')
    - Valid store references
    - Positive quantity (> 0)
    - Positive unit_price (> 0)
    - Non-negative discount (>= 0)
    - Non-negative net_sales (>= 0)
    - Correct gross_amount calculation (round(quantity * unit_price, 2))
    - Correct net_sales calculation (round(gross_amount - discount, 2))
    """
    validated_at = _utc_iso()
    sales = _norm_columns(sales_df)
    cust = _norm_columns(customers_df)
    prod = _norm_columns(products_df)
    stor = _norm_columns(stores_df)
    total = int(len(sales))

    results: list[dict[str, Any]] = []

    def add_result(
        check_name: str,
        failed_count: int,
        sample_issues: str,
        explanation: str,
        *,
        table_name: str = "sales",
        status_override: str | None = None,
    ) -> None:
        status = status_override or ("PASS" if failed_count == 0 else "FAIL")
        results.append(
            {
                "run_id": run_id,
                "check_name": check_name,
                "table_name": table_name,
                "records_checked": total,
                "failed_count": int(failed_count),
                "status": status,
                "sample_issues": sample_issues,
                "explanation": explanation,
                "validated_at_utc": validated_at,
            }
        )

    if total == 0:
        for name in (
            "no_duplicate_order_ids",
            "valid_customer_references",
            "valid_product_references",
            "active_product_references",
            "valid_store_references",
            "positive_quantity",
            "positive_unit_price",
            "non_negative_discount",
            "non_negative_net_sales",
            "gross_amount_calculation",
            "net_sales_calculation",
        ):
            add_result(
                name,
                0,
                "",
                "No sales rows present to validate.",
                status_override="WARN",
            )
    else:
        # 1. No duplicate order_ids
        order_ids = [_norm_id(v) for v in sales.get("order_id", pd.Series(dtype=str)).tolist()]
        oid_series = pd.Series(order_ids, dtype=str)
        dup_mask = (oid_series == "") | oid_series.duplicated(keep=False)
        dup_ids = [oid if oid else "<BLANK>" for oid in oid_series[dup_mask].tolist()]
        dup_extra = int(oid_series[oid_series != ""].duplicated().sum()) + int((oid_series == "").sum())
        add_result(
            "no_duplicate_order_ids",
            dup_extra,
            _sample_list(dup_ids),
            (
                "All order_id values in sales are unique and non-blank."
                if dup_extra == 0
                else f"Detected {dup_extra} duplicate/blank order_id row(s)."
            ),
        )

        # 2. Customer references
        cust_keys = (
            {_norm_id(v) for v in cust["customer_id"].tolist() if _norm_id(v)}
            if "customer_id" in cust.columns
            else set()
        )
        bad_cust = [
            f"{_norm_id(r.get('order_id'))}:{_norm_id(r.get('customer_id')) or '<BLANK>'}"
            for _, r in sales.iterrows()
            if _norm_id(r.get("customer_id")) not in cust_keys
        ]
        add_result(
            "valid_customer_references",
            len(bad_cust),
            _sample_list(bad_cust),
            (
                "All sales customer_id references exist in customers."
                if not bad_cust
                else f"{len(bad_cust)} sales row(s) have invalid customer_id references."
            ),
        )

        # 3. Product references & active flag
        prod_active_map: dict[str, str] = {}
        if "product_id" in prod.columns:
            for _, r in prod.iterrows():
                pid = _norm_id(r.get("product_id"))
                if pid:
                    prod_active_map[pid] = _norm_id(r.get("active_flag"))
        bad_prod = [
            f"{_norm_id(r.get('order_id'))}:{_norm_id(r.get('product_id')) or '<BLANK>'}"
            for _, r in sales.iterrows()
            if _norm_id(r.get("product_id")) not in prod_active_map
        ]
        add_result(
            "valid_product_references",
            len(bad_prod),
            _sample_list(bad_prod),
            (
                "All sales product_id references exist in products."
                if not bad_prod
                else f"{len(bad_prod)} sales row(s) have invalid product_id references."
            ),
        )

        inactive_prod = [
            f"{_norm_id(r.get('order_id'))}:{_norm_id(r.get('product_id'))}"
            for _, r in sales.iterrows()
            if _norm_id(r.get("product_id")) in prod_active_map
            and "active_flag" in prod.columns
            and prod_active_map[_norm_id(r.get("product_id"))] != "Y"
        ]
        add_result(
            "active_product_references",
            len(inactive_prod),
            _sample_list(inactive_prod),
            (
                "All sales reference active products (active_flag='Y')."
                if not inactive_prod
                else f"{len(inactive_prod)} sales row(s) reference inactive products."
            ),
        )

        # 4. Store references
        store_keys = (
            {_norm_id(v) for v in stor["store_id"].tolist() if _norm_id(v)}
            if "store_id" in stor.columns
            else set()
        )
        bad_store = [
            f"{_norm_id(r.get('order_id'))}:{_norm_id(r.get('store_id')) or '<BLANK>'}"
            for _, r in sales.iterrows()
            if _norm_id(r.get("store_id")) not in store_keys
        ]
        add_result(
            "valid_store_references",
            len(bad_store),
            _sample_list(bad_store),
            (
                "All sales store_id references exist in stores."
                if not bad_store
                else f"{len(bad_store)} sales row(s) have invalid store_id references."
            ),
        )

        # 5. Numeric & financial calculations
        bad_qty: list[str] = []
        bad_price: list[str] = []
        bad_disc: list[str] = []
        bad_net: list[str] = []
        bad_gross_calc: list[str] = []
        bad_net_calc: list[str] = []

        for _, r in sales.iterrows():
            oid = _norm_id(r.get("order_id")) or "<NO_ID>"
            qty = _to_decimal(r.get("quantity"))
            price = _to_decimal(r.get("unit_price"))
            disc = _to_decimal(r.get("discount"))
            gross = _to_decimal(r.get("gross_amount"))
            net = _to_decimal(r.get("net_sales"))

            if qty is None or qty <= 0:
                bad_qty.append(f"{oid}(qty={r.get('quantity')})")
            if price is None or price <= 0:
                bad_price.append(f"{oid}(price={r.get('unit_price')})")
            if disc is None or disc < 0:
                bad_disc.append(f"{oid}(disc={r.get('discount')})")
            if net is None or net < 0:
                bad_net.append(f"{oid}(net={r.get('net_sales')})")

            if qty is not None and price is not None and gross is not None:
                expected_gross = _round2(qty * price)
                if abs(_round2(gross) - expected_gross) > amount_tolerance:
                    bad_gross_calc.append(f"{oid}(got={gross},exp={expected_gross})")
            else:
                bad_gross_calc.append(f"{oid}(missing_values)")

            if gross is not None and disc is not None and net is not None:
                expected_net = _round2(gross - disc)
                if abs(_round2(net) - expected_net) > amount_tolerance:
                    bad_net_calc.append(f"{oid}(got={net},exp={expected_net})")
            else:
                bad_net_calc.append(f"{oid}(missing_values)")

        add_result(
            "positive_quantity",
            len(bad_qty),
            _sample_list(bad_qty),
            "All quantities are positive." if not bad_qty else f"{len(bad_qty)} row(s) have non-positive/invalid quantity.",
        )
        add_result(
            "positive_unit_price",
            len(bad_price),
            _sample_list(bad_price),
            "All unit_price values are positive." if not bad_price else f"{len(bad_price)} row(s) have non-positive/invalid unit_price.",
        )
        add_result(
            "non_negative_discount",
            len(bad_disc),
            _sample_list(bad_disc),
            "All discount values are non-negative." if not bad_disc else f"{len(bad_disc)} row(s) have negative/invalid discount.",
        )
        add_result(
            "non_negative_net_sales",
            len(bad_net),
            _sample_list(bad_net),
            "All net_sales values are non-negative." if not bad_net else f"{len(bad_net)} row(s) have negative/invalid net_sales.",
        )
        add_result(
            "gross_amount_calculation",
            len(bad_gross_calc),
            _sample_list(bad_gross_calc),
            (
                "All rows satisfy gross_amount = round(quantity * unit_price, 2)."
                if not bad_gross_calc
                else f"{len(bad_gross_calc)} row(s) failed gross_amount calculation check."
            ),
        )
        add_result(
            "net_sales_calculation",
            len(bad_net_calc),
            _sample_list(bad_net_calc),
            (
                "All rows satisfy net_sales = round(gross_amount - discount, 2)."
                if not bad_net_calc
                else f"{len(bad_net_calc)} row(s) failed net_sales calculation check."
            ),
        )

    validation_df = pd.DataFrame(results)
    if save_report:
        out = Path(output_path)
        out.parent.mkdir(parents=True, exist_ok=True)
        validation_df.to_csv(out, index=False, encoding="utf-8")

    failed_checks = validation_df[validation_df["status"] == "FAIL"]["check_name"].tolist()
    summary = {
        "run_id": run_id,
        "passed": len(failed_checks) == 0,
        "total_checks": int(len(validation_df)),
        "passed_count": int((validation_df["status"] == "PASS").sum()),
        "warn_count": int((validation_df["status"] == "WARN").sum()),
        "failed_count": int(len(failed_checks)),
        "failed_checks": failed_checks,
        "records_checked": total,
    }
    return validation_df, summary


def main() -> int:
    parser = argparse.ArgumentParser(
        description="NovaMart ETL - Member 4: Reconcile source/valid/rejected vs MySQL warehouse."
    )
    parser.add_argument("--run-id", type=str, default=None, help="Specific ETL run_id to reconcile.")
    parser.add_argument(
        "--source-csv",
        type=str,
        default=str(PROJECT_ROOT / "data" / "extracted" / "sales_orders_extracted.csv"),
    )
    parser.add_argument(
        "--valid-csv",
        type=str,
        default=str(PROJECT_ROOT / "valid_sales.csv"),
    )
    parser.add_argument(
        "--rejected-csv",
        type=str,
        default=str(PROJECT_ROOT / "rejected_records.csv"),
    )
    args = parser.parse_args()

    source_df = pd.read_csv(args.source_csv, dtype=str, keep_default_na=False)
    valid_df = pd.read_csv(args.valid_csv, dtype=str, keep_default_na=False)
    rejected_df = pd.read_csv(args.rejected_csv, dtype=str, keep_default_na=False)

    try:
        wh = fetch_warehouse_tables(run_id=args.run_id)
    except Exception as err:
        print(f"ERROR: Could not read MySQL warehouse tables: {err}")
        return 1

    rec_df, rec_summary = reconcile_pipeline_data(
        source_df=source_df,
        valid_df=valid_df,
        rejected_df=rejected_df,
        loaded_df=wh["sales"],
        customers_df=wh["customers"],
        products_df=wh["products"],
        stores_df=wh["stores"],
        run_id=args.run_id or "LATEST_WAREHOUSE",
    )
    pl_df, pl_summary = run_post_load_validation(
        sales_df=wh["sales"],
        customers_df=wh["customers"],
        products_df=wh["products"],
        stores_df=wh["stores"],
        run_id=args.run_id or "LATEST_WAREHOUSE",
    )
    print(rec_df[["check_name", "source_value", "target_value", "discrepancy", "status"]].to_string(index=False))
    print("\nPost-Load Validation:")
    print(pl_df[["check_name", "records_checked", "failed_count", "status"]].to_string(index=False))
    return 0 if (rec_summary["passed"] and pl_summary["passed"]) else 1


if __name__ == "__main__":
    sys.exit(main())
