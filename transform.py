"""
Member 2 - Data Transformation (NovaMart ETL Pipeline)
Author: Tanya (Data Engineer 2)

Consumes validated records from validate.py and produces cleaned, standardised,
and enriched datasets ready for Member 3 (MySQL loading):
1. Standardises column names (lowercase snake_case) and trims whitespace.
2. Casts sales columns to proper data types (int, float rounded to 2 dp, ISO date).
3. Calculates derived financial columns:
   - gross_amount = round(quantity * unit_price, 2)
   - net_sales    = round(gross_amount - discount, 2)
4. Standardises master datasets (customers.city, products.category, email casing, prices).
5. Writes:
   - valid_sales.csv
   - rejected_records.csv
   - data/transformed/customers_clean.csv
   - data/transformed/products_clean.csv
   - data/transformed/stores_clean.csv
   - data/transformed/validation_summary.json
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path
from typing import Any

import pandas as pd

from validate import (
    DEFAULT_CONFIG_PATH,
    DEFAULT_REJECTED_PATH,
    DEFAULT_SUMMARY_PATH,
    run_validation,
)


BASE_DIR = Path(__file__).resolve().parent
DEFAULT_VALID_SALES_PATH = BASE_DIR / "valid_sales.csv"
DEFAULT_TRANSFORMED_DIR = BASE_DIR / "data" / "transformed"


def _standardise_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Convert column names to lowercase snake_case with stripped whitespace."""
    out = df.copy()
    new_cols: list[str] = []
    for col in out.columns:
        cleaned = re.sub(r"[^a-zA-Z0-9]+", "_", str(col).strip().lower()).strip("_")
        new_cols.append(cleaned)
    out.columns = new_cols
    return out


def _trim_and_title(series: pd.Series) -> pd.Series:
    """Trim whitespace and apply title casing (handling '&' cleanly)."""
    return (
        series.astype(str)
        .str.strip()
        .str.replace(r"\s+", " ", regex=True)
        .str.title()
    )


def transform_sales(valid_sales_df: pd.DataFrame) -> pd.DataFrame:
    """
    Standardise valid sales records and calculate gross_amount and net_sales.
    """
    df = _standardise_columns(valid_sales_df)

    # Standardise identifiers & text
    for id_col in ("order_id", "customer_id", "product_id", "store_id"):
        df[id_col] = df[id_col].astype(str).str.strip().str.upper()

    # Standardise date to ISO YYYY-MM-DD
    df["order_date"] = pd.to_datetime(df["order_date"], format="%Y-%m-%d").dt.strftime("%Y-%m-%d")

    # Standardise numeric types
    df["quantity"] = pd.to_numeric(df["quantity"]).astype("int64")
    df["unit_price"] = pd.to_numeric(df["unit_price"]).round(2).astype("float64")
    df["discount"] = pd.to_numeric(df["discount"]).round(2).astype("float64")

    # Derived financial calculations
    df["gross_amount"] = (df["quantity"] * df["unit_price"]).round(2)
    df["net_sales"] = (df["gross_amount"] - df["discount"]).round(2)

    ordered_cols = [
        "order_id",
        "order_date",
        "customer_id",
        "product_id",
        "store_id",
        "quantity",
        "unit_price",
        "discount",
        "gross_amount",
        "net_sales",
    ]
    return df[ordered_cols].reset_index(drop=True)


def transform_customers(customers_df: pd.DataFrame) -> pd.DataFrame:
    """Standardise customer master data (trim whitespace, title-case city, lowercase email)."""
    df = _standardise_columns(customers_df)
    df["customer_id"] = df["customer_id"].astype(str).str.strip().str.upper()
    df["customer_name"] = df["customer_name"].astype(str).str.strip().str.replace(r"\s+", " ", regex=True)
    df["email"] = df["email"].astype(str).str.strip().str.lower()
    df["city"] = _trim_and_title(df["city"])
    df["registration_date"] = pd.to_datetime(
        df["registration_date"], format="%Y-%m-%d"
    ).dt.strftime("%Y-%m-%d")
    return df.reset_index(drop=True)


def transform_products(products_df: pd.DataFrame) -> pd.DataFrame:
    """Standardise product master data (trim & title-case category, float price, uppercase flag)."""
    df = _standardise_columns(products_df)
    df["product_id"] = df["product_id"].astype(str).str.strip().str.upper()
    df["product_name"] = df["product_name"].astype(str).str.strip().str.replace(r"\s+", " ", regex=True)
    df["category"] = _trim_and_title(df["category"])
    df["standard_price"] = pd.to_numeric(df["standard_price"]).round(2).astype("float64")
    df["active_flag"] = df["active_flag"].astype(str).str.strip().str.upper()
    return df.reset_index(drop=True)


def transform_stores(stores_df: pd.DataFrame) -> pd.DataFrame:
    """Standardise store master data."""
    df = _standardise_columns(stores_df)
    df["store_id"] = df["store_id"].astype(str).str.strip().str.upper()
    df["store_name"] = df["store_name"].astype(str).str.strip().str.replace(r"\s+", " ", regex=True)
    df["city"] = _trim_and_title(df["city"])
    df["region"] = _trim_and_title(df["region"])
    return df.reset_index(drop=True)


def run_transformation(
    config_path: str | Path = DEFAULT_CONFIG_PATH,
    use_extract_module: bool = False,
    save_outputs: bool = True,
    valid_sales_path: str | Path = DEFAULT_VALID_SALES_PATH,
    rejected_path: str | Path = DEFAULT_REJECTED_PATH,
    transformed_dir: str | Path = DEFAULT_TRANSFORMED_DIR,
    summary_path: str | Path = DEFAULT_SUMMARY_PATH,
    verbose: bool = True,
) -> tuple[dict[str, pd.DataFrame], pd.DataFrame, dict[str, Any]]:
    """
    Execute Member 2 end-to-end validation and transformation.

    Returns:
        transformed_dfs: dict with keys 'sales', 'customers', 'products', 'stores'
        rejected_df: DataFrame of rejected sales records with rejection reasons
        summary: dict combining validation metrics and transformed financial totals
    """
    valid_raw_df, rejected_df, extracted_dfs, val_summary = run_validation(
        config_path=config_path,
        use_extract_module=use_extract_module,
        save_outputs=False,
        verbose=verbose,
    )

    sales_clean = transform_sales(valid_raw_df)
    customers_clean = transform_customers(extracted_dfs["customers"])
    products_clean = transform_products(extracted_dfs["products"])
    stores_clean = transform_stores(extracted_dfs["stores"])

    transformed_dfs = {
        "sales": sales_clean,
        "customers": customers_clean,
        "products": products_clean,
        "stores": stores_clean,
    }

    total_gross = round(float(sales_clean["gross_amount"].sum()), 2)
    total_discount = round(float(sales_clean["discount"].sum()), 2)
    total_net_sales = round(float(sales_clean["net_sales"].sum()), 2)

    summary: dict[str, Any] = {
        **val_summary,
        "stage": "validate_and_transform",
        "total_gross_amount": total_gross,
        "total_discount": total_discount,
        "total_net_sales": total_net_sales,
        "master_row_counts": {
            "customers": int(len(customers_clean)),
            "products": int(len(products_clean)),
            "stores": int(len(stores_clean)),
        },
        "outputs": {
            "valid_sales_csv": str(Path(valid_sales_path).name),
            "rejected_records_csv": str(Path(rejected_path).name),
            "customers_clean_csv": "data/transformed/customers_clean.csv",
            "products_clean_csv": "data/transformed/products_clean.csv",
            "stores_clean_csv": "data/transformed/stores_clean.csv",
        },
    }

    if save_outputs:
        out_dir = Path(transformed_dir)
        out_dir.mkdir(parents=True, exist_ok=True)

        valid_out = Path(valid_sales_path)
        rej_out = Path(rejected_path)
        valid_out.parent.mkdir(parents=True, exist_ok=True)
        rej_out.parent.mkdir(parents=True, exist_ok=True)

        sales_clean.to_csv(valid_out, index=False, encoding="utf-8")
        rejected_df.to_csv(rej_out, index=False, encoding="utf-8")
        customers_clean.to_csv(out_dir / "customers_clean.csv", index=False, encoding="utf-8")
        products_clean.to_csv(out_dir / "products_clean.csv", index=False, encoding="utf-8")
        stores_clean.to_csv(out_dir / "stores_clean.csv", index=False, encoding="utf-8")

        sum_out = Path(summary_path)
        sum_out.parent.mkdir(parents=True, exist_ok=True)
        with sum_out.open("w", encoding="utf-8") as fh:
            json.dump(summary, fh, indent=2)

    if verbose:
        print("MEMBER 2 - DATA TRANSFORMATION SUMMARY")
        print("-" * 72)
        print(f"Transformed sales rows : {len(sales_clean)}")
        print(f"Total gross_amount     : {total_gross:,.2f}")
        print(f"Total discount         : {total_discount:,.2f}")
        print(f"Total net_sales        : {total_net_sales:,.2f}")
        print(
            f"Cleaned masters        : customers={len(customers_clean)}, "
            f"products={len(products_clean)}, stores={len(stores_clean)}"
        )
        if save_outputs:
            print(f"Saved valid_sales.csv  : {Path(valid_sales_path).resolve()}")
            print(f"Saved rejected CSV     : {Path(rejected_path).resolve()}")
            print(f"Saved transformed dir  : {Path(transformed_dir).resolve()}")
            print(f"Saved summary JSON     : {Path(summary_path).resolve()}")
        print("=" * 72)

    return transformed_dfs, rejected_df, summary


def main() -> int:
    parser = argparse.ArgumentParser(
        description="NovaMart ETL - Member 2: Validate and transform extracted data."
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
        help="Run transformation without writing output files.",
    )
    args = parser.parse_args()

    _, _, summary = run_transformation(
        config_path=args.config,
        use_extract_module=args.run_extract,
        save_outputs=not args.no_save,
        verbose=True,
    )
    return 0 if summary["status"] == "SUCCESS" else 1


if __name__ == "__main__":
    sys.exit(main())
