"""
Member 2 - Data Validation (NovaMart ETL Pipeline)
Author: Tanya (Data Engineer 2)

Validates extracted datasets produced by Member 1:
1. Loads extracted CSVs from data/extracted/ (or directly via extract.extract_data()).
2. Checks required order_id presence and detects exact & conflicting duplicate order IDs.
3. Validates order_date format and calendar validity (YYYY-MM-DD).
4. Validates referential integrity against customers, products (must be active: active_flag='Y'),
   and stores master tables.
5. Validates quantity (positive integer), unit_price (positive number), discount (non-negative
   number and <= quantity * unit_price).
6. Separates valid and rejected records, recording all applicable rejection reasons per row.
7. Optionally writes rejected_records.csv (and a validation summary JSON).
"""

from __future__ import annotations

import argparse
import json
import sys
import uuid
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

import pandas as pd


DEFAULT_CONFIG_PATH = Path(__file__).resolve().parent / "config.json"
DEFAULT_REJECTED_PATH = Path(__file__).resolve().parent / "rejected_records.csv"
DEFAULT_SUMMARY_PATH = (
    Path(__file__).resolve().parent / "data" / "transformed" / "validation_summary.json"
)

SALES_COMPARE_COLUMNS = [
    "order_id",
    "order_date",
    "customer_id",
    "product_id",
    "quantity",
    "unit_price",
    "discount",
    "store_id",
]


def load_config(config_path: str | Path = DEFAULT_CONFIG_PATH) -> dict[str, Any]:
    """Load pipeline configuration from config.json."""
    path = Path(config_path)
    if not path.exists():
        raise FileNotFoundError(f"Configuration file not found: {path}")
    with path.open("r", encoding="utf-8") as fh:
        return json.load(fh)


def load_extracted_data(
    config_path: str | Path = DEFAULT_CONFIG_PATH,
    use_extract_module: bool = False,
) -> dict[str, pd.DataFrame]:
    """
    Receive Member 1's extracted datasets as raw string DataFrames (no unintended NA coercion).

    By default reads from data/extracted/*_extracted.csv so Member 1's manifest and
    profiling_report.csv are not overwritten. Set use_extract_module=True to invoke
    extract.extract_data(save_outputs=False) directly.
    """
    if use_extract_module:
        from extract import extract_data

        extracted_dfs, _, manifest = extract_data(
            config_path=config_path,
            save_outputs=False,
            verbose=False,
        )
        if manifest.get("status") != "SUCCESS":
            raise RuntimeError(
                f"Extraction failed with errors: {manifest.get('errors', [])}"
            )
        return extracted_dfs

    base_dir = Path(config_path).resolve().parent
    config = load_config(config_path)
    extracted_dir = (base_dir / config["extracted_dir"]).resolve()

    datasets: dict[str, pd.DataFrame] = {}
    for dataset_name in config["sources"].keys():
        csv_path = extracted_dir / f"{dataset_name}_extracted.csv"
        if not csv_path.exists():
            raise FileNotFoundError(
                f"Extracted file not found: {csv_path}. "
                f"Run Member 1's extract.py first or pass --run-extract."
            )
        datasets[dataset_name] = pd.read_csv(csv_path, dtype=str, keep_default_na=False)
    return datasets


def _clean_str(value: Any) -> str:
    """Convert a cell value to a stripped string."""
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return ""
    return str(value).strip()


def _parse_decimal(value: str) -> Decimal | None:
    """Safely parse a string into a finite Decimal, returning None on failure."""
    try:
        dec = Decimal(value)
        if not dec.is_finite():
            return None
        return dec
    except (InvalidOperation, ValueError):
        return None


def _is_valid_iso_date(value: str) -> bool:
    """Check strict YYYY-MM-DD format and real calendar date validity."""
    if len(value) != 10:
        return False
    try:
        datetime.strptime(value, "%Y-%m-%d")
        return True
    except ValueError:
        return False


def _row_signature(row: dict[str, str]) -> tuple[str, ...]:
    """Return a canonical tuple of key sales fields to distinguish exact vs conflicting dupes."""
    return tuple(_clean_str(row.get(col, "")) for col in SALES_COMPARE_COLUMNS)


def validate_sales_data(
    sales_df: pd.DataFrame,
    customers_df: pd.DataFrame,
    products_df: pd.DataFrame,
    stores_df: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.DataFrame, dict[str, Any]]:
    """
    Validate sales_orders against business rules and master reference tables.

    Returns:
        valid_df: DataFrame of rows passing all validation checks.
        rejected_df: DataFrame of rejected rows with 'rejection_reason' and 'validated_at_utc'.
        metrics: dict summarizing row counts, rejection rate, and breakdown by reason code.
    """
    validated_at = datetime.now(timezone.utc).isoformat()

    # Build reference lookups from Member 1's master datasets
    valid_customers = {
        _clean_str(cid).upper()
        for cid in customers_df["customer_id"].tolist()
        if _clean_str(cid)
    }
    valid_stores = {
        _clean_str(sid).upper()
        for sid in stores_df["store_id"].tolist()
        if _clean_str(sid)
    }
    product_active_map: dict[str, str] = {}
    for _, prow in products_df.iterrows():
        pid = _clean_str(prow["product_id"]).upper()
        if pid:
            product_active_map[pid] = _clean_str(prow["active_flag"]).upper()

    # Normalise column names on a working copy so lookup works even with padded headers
    working_sales = sales_df.copy()
    working_sales.columns = [str(c).strip().lower() for c in working_sales.columns]

    seen_order_signatures: dict[str, tuple[str, ...]] = {}
    valid_rows: list[dict[str, Any]] = []
    rejected_rows: list[dict[str, Any]] = []
    reason_counts: dict[str, int] = {}

    for idx, row_series in working_sales.iterrows():
        row_dict = {col: _clean_str(row_series[col]) for col in working_sales.columns}
        reasons: list[str] = []

        order_id = row_dict.get("order_id", "")
        order_id_key = order_id.upper()
        order_date = row_dict.get("order_date", "")
        customer_id = row_dict.get("customer_id", "").upper()
        product_id = row_dict.get("product_id", "").upper()
        store_id = row_dict.get("store_id", "").upper()
        quantity_raw = row_dict.get("quantity", "")
        unit_price_raw = row_dict.get("unit_price", "")
        discount_raw = row_dict.get("discount", "")

        # 1. Order ID presence & duplicate check
        if not order_id:
            reasons.append("MISSING_ORDER_ID")
        else:
            sig = _row_signature(row_dict)
            if order_id_key in seen_order_signatures:
                if seen_order_signatures[order_id_key] == sig:
                    reasons.append("DUPLICATE_ORDER_ID_EXACT")
                else:
                    reasons.append("DUPLICATE_ORDER_ID_CONFLICT")
            else:
                seen_order_signatures[order_id_key] = sig

        # 2. Order date validation
        if not order_date:
            reasons.append("MISSING_ORDER_DATE")
        elif not _is_valid_iso_date(order_date):
            reasons.append(f"INVALID_ORDER_DATE({order_date})")

        # 3. Customer reference check
        if not customer_id:
            reasons.append("MISSING_CUSTOMER_ID")
        elif customer_id not in valid_customers:
            reasons.append(f"INVALID_CUSTOMER_REF({customer_id})")

        # 4. Product reference & active flag check
        if not product_id:
            reasons.append("MISSING_PRODUCT_ID")
        elif product_id not in product_active_map:
            reasons.append(f"INVALID_PRODUCT_REF({product_id})")
        elif product_active_map[product_id] != "Y":
            reasons.append(f"INACTIVE_PRODUCT({product_id})")

        # 5. Store reference check
        if not store_id:
            reasons.append("MISSING_STORE_ID")
        elif store_id not in valid_stores:
            reasons.append(f"INVALID_STORE_REF({store_id})")

        # 6. Quantity validation (positive integer)
        qty_dec: Decimal | None = None
        if not quantity_raw:
            reasons.append("MISSING_QUANTITY")
        else:
            parsed_qty = _parse_decimal(quantity_raw)
            if parsed_qty is None:
                reasons.append(f"NON_NUMERIC_QUANTITY({quantity_raw})")
            elif parsed_qty != parsed_qty.to_integral_value():
                reasons.append(f"FRACTIONAL_QUANTITY({quantity_raw})")
            elif parsed_qty <= 0:
                reasons.append(f"INVALID_QUANTITY({quantity_raw})")
            else:
                qty_dec = parsed_qty

        # 7. Unit price validation (positive decimal)
        price_dec: Decimal | None = None
        if not unit_price_raw:
            reasons.append("MISSING_UNIT_PRICE")
        else:
            parsed_price = _parse_decimal(unit_price_raw)
            if parsed_price is None:
                reasons.append(f"NON_NUMERIC_UNIT_PRICE({unit_price_raw})")
            elif parsed_price <= 0:
                reasons.append(f"INVALID_UNIT_PRICE({unit_price_raw})")
            else:
                price_dec = parsed_price

        # 8. Discount validation (non-negative & <= gross amount)
        if not discount_raw:
            reasons.append("MISSING_DISCOUNT")
        else:
            parsed_disc = _parse_decimal(discount_raw)
            if parsed_disc is None:
                reasons.append(f"NON_NUMERIC_DISCOUNT({discount_raw})")
            elif parsed_disc < 0:
                reasons.append(f"NEGATIVE_DISCOUNT({discount_raw})")
            elif qty_dec is not None and price_dec is not None:
                gross = qty_dec * price_dec
                if parsed_disc > gross:
                    reasons.append(
                        f"DISCOUNT_EXCEEDS_GROSS_AMOUNT(discount={discount_raw},gross={gross:.2f})"
                    )

        if reasons:
            for r in reasons:
                code = r.split("(", 1)[0]
                reason_counts[code] = reason_counts.get(code, 0) + 1
            rejected_entry = {col: _clean_str(row_series[col]) for col in working_sales.columns}
            rejected_entry["source_row_number"] = int(idx) + 2  # +2 accounts for 1-based + header
            rejected_entry["rejection_reason"] = "; ".join(reasons)
            rejected_entry["validated_at_utc"] = validated_at
            rejected_rows.append(rejected_entry)
        else:
            valid_rows.append(row_dict)

    valid_cols = list(working_sales.columns)
    rejected_cols = valid_cols + ["source_row_number", "rejection_reason", "validated_at_utc"]

    valid_df = pd.DataFrame(valid_rows, columns=valid_cols)
    rejected_df = pd.DataFrame(rejected_rows, columns=rejected_cols)

    total_rows = len(working_sales)
    valid_count = len(valid_df)
    rejected_count = len(rejected_df)
    rejection_rate_pct = round((rejected_count / total_rows) * 100, 2) if total_rows > 0 else 0.0

    metrics: dict[str, Any] = {
        "total_source_rows": total_rows,
        "valid_row_count": valid_count,
        "rejected_row_count": rejected_count,
        "rejection_rate_pct": rejection_rate_pct,
        "rejection_reason_breakdown": dict(sorted(reason_counts.items())),
        "validated_at_utc": validated_at,
    }
    return valid_df, rejected_df, metrics


def run_validation(
    config_path: str | Path = DEFAULT_CONFIG_PATH,
    use_extract_module: bool = False,
    save_outputs: bool = True,
    rejected_output_path: str | Path = DEFAULT_REJECTED_PATH,
    summary_output_path: str | Path = DEFAULT_SUMMARY_PATH,
    verbose: bool = True,
) -> tuple[pd.DataFrame, pd.DataFrame, dict[str, pd.DataFrame], dict[str, Any]]:
    """Load Member 1's extracted data, validate sales records, and optionally write outputs."""
    run_id = f"VAL_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:6].upper()}"
    extracted_dfs = load_extracted_data(
        config_path=config_path,
        use_extract_module=use_extract_module,
    )

    valid_df, rejected_df, metrics = validate_sales_data(
        sales_df=extracted_dfs["sales_orders"],
        customers_df=extracted_dfs["customers"],
        products_df=extracted_dfs["products"],
        stores_df=extracted_dfs["stores"],
    )

    config = load_config(config_path)
    max_rejection_pct = float(
        config.get("validation_thresholds", {}).get("max_rejection_rate_pct", 35.0)
    )
    threshold_exceeded = metrics["rejection_rate_pct"] > max_rejection_pct

    summary: dict[str, Any] = {
        "run_id": run_id,
        "pipeline_name": config.get("pipeline_name"),
        "batch_name": config.get("batch_name"),
        "stage": "validate",
        "status": "FAILED" if threshold_exceeded else "SUCCESS",
        "max_rejection_rate_pct": max_rejection_pct,
        "threshold_exceeded": threshold_exceeded,
        **metrics,
    }

    if save_outputs:
        rej_path = Path(rejected_output_path)
        rej_path.parent.mkdir(parents=True, exist_ok=True)
        rejected_df.to_csv(rej_path, index=False, encoding="utf-8")

        sum_path = Path(summary_output_path)
        sum_path.parent.mkdir(parents=True, exist_ok=True)
        with sum_path.open("w", encoding="utf-8") as fh:
            json.dump(summary, fh, indent=2)

    if verbose:
        print("=" * 72)
        print("MEMBER 2 - DATA VALIDATION SUMMARY (NovaMart ETL Pipeline)")
        print("-" * 72)
        print(f"Run ID            : {run_id}")
        print(f"Status            : {summary['status']}")
        print(f"Source rows       : {metrics['total_source_rows']}")
        print(f"Valid rows        : {metrics['valid_row_count']}")
        print(f"Rejected rows     : {metrics['rejected_row_count']} ({metrics['rejection_rate_pct']}%)")
        print(f"Threshold max (%) : {max_rejection_pct}")
        if metrics["rejection_reason_breakdown"]:
            print("Rejection reasons :")
            for code, count in metrics["rejection_reason_breakdown"].items():
                print(f"  - {code:<32} {count}")
        if save_outputs:
            print(f"Rejected CSV      : {Path(rejected_output_path).resolve()}")
            print(f"Summary JSON      : {Path(summary_output_path).resolve()}")
        print("=" * 72)

    return valid_df, rejected_df, extracted_dfs, summary


def main() -> int:
    parser = argparse.ArgumentParser(
        description="NovaMart ETL - Member 2: Validate extracted sales data."
    )
    parser.add_argument(
        "--config",
        type=str,
        default=str(DEFAULT_CONFIG_PATH),
        help="Path to JSON configuration file (default: config.json).",
    )
    parser.add_argument(
        "--run-extract",
        action="store_true",
        help="Invoke Member 1's extract.extract_data() in memory instead of reading data/extracted/.",
    )
    parser.add_argument(
        "--no-save",
        action="store_true",
        help="Run validation without writing rejected_records.csv or validation_summary.json.",
    )
    args = parser.parse_args()

    _, _, _, summary = run_validation(
        config_path=args.config,
        use_extract_module=args.run_extract,
        save_outputs=not args.no_save,
        verbose=True,
    )
    return 0 if summary["status"] == "SUCCESS" else 1


if __name__ == "__main__":
    sys.exit(main())
