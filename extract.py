"""
Member 1 - Data Extraction & Source Profiling (NovaMart ETL Pipeline)

Reusable extraction and profiling module that:
1. Reads configuration from config.json (file paths, required schemas, thresholds).
2. Extracts all four source CSV files using Pandas (customers, products, stores, sales_orders).
3. Performs schema validation (detects missing required columns and empty files).
4. Profiles row counts, columns, data types, null counts, empty strings, duplicate rows,
   key-column duplicates, unique value counts, and sample values.
5. Saves a column-level profiling report to profiling_report.csv.
6. Exports raw extracted CSV copies and extraction_manifest.json for Member 2 handover.
"""

from __future__ import annotations

import argparse
import json
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd


DEFAULT_CONFIG_PATH = Path(__file__).resolve().parent / "config.json"


def load_config(config_path: str | Path = DEFAULT_CONFIG_PATH) -> dict[str, Any]:
    """Load pipeline configuration from a JSON file."""
    path = Path(config_path)
    if not path.exists():
        raise FileNotFoundError(f"Configuration file not found: {path}")
    with path.open("r", encoding="utf-8") as fh:
        return json.load(fh)


def _check_schema(
    df: pd.DataFrame,
    required_columns: list[str],
    row_count: int,
) -> tuple[str, list[str], list[str]]:
    """Validate required columns and emptiness; return (status, missing_cols, extra_cols)."""
    actual_cols = [str(c).strip() for c in df.columns]
    missing_cols = [c for c in required_columns if c not in actual_cols]
    extra_cols = [c for c in actual_cols if c not in required_columns]

    if missing_cols:
        return "MISSING_REQUIRED_COLUMNS", missing_cols, extra_cols
    if row_count == 0:
        return "EMPTY_FILE", missing_cols, extra_cols
    if extra_cols:
        return "EXTRA_COLUMNS", missing_cols, extra_cols
    return "OK", missing_cols, extra_cols


def _safe_sample_values(series: pd.Series, max_samples: int = 3) -> str:
    """Return up to max_samples distinct non-null values as a pipe-separated string."""
    non_null = series.dropna().astype(str)
    distinct = non_null.drop_duplicates().head(max_samples).tolist()
    return " | ".join(distinct)


def _display_path(path: Path, base_dir: Path) -> str:
    """Return a clean POSIX relative path when inside base_dir, else string path."""
    try:
        return path.resolve().relative_to(base_dir.resolve()).as_posix()
    except ValueError:
        return str(path)


def profile_dataframe(
    dataset_name: str,
    source_file: str,
    df_typed: pd.DataFrame,
    df_raw: pd.DataFrame,
    primary_key: str,
    required_columns: list[str],
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """
    Generate column-level profiling records and a dataset-level summary dict.

    df_typed is read with default pandas type inference (for dtype & null profiling).
    df_raw is read with dtype=str, keep_default_na=False (for whitespace-only detection).
    """
    row_count = int(len(df_typed))
    col_count = int(len(df_typed.columns))
    duplicate_row_count = int(df_typed.duplicated().sum()) if row_count > 0 else 0

    schema_status, missing_cols, extra_cols = _check_schema(
        df_typed, required_columns, row_count
    )

    pk_present = primary_key in df_typed.columns
    pk_null_count = int(df_typed[primary_key].isna().sum()) if pk_present else None
    pk_duplicate_count = (
        int(df_typed[primary_key].dropna().duplicated().sum())
        if pk_present and row_count > 0
        else None
    )

    profile_rows: list[dict[str, Any]] = []
    total_nulls = 0

    for col in df_typed.columns:
        series = df_typed[col]
        null_count = int(series.isna().sum())
        non_null_count = row_count - null_count
        null_pct = round((null_count / row_count) * 100, 2) if row_count > 0 else 0.0
        unique_count = int(series.nunique(dropna=True))

        # Count empty or whitespace-only cells in the raw string view
        raw_series = df_raw[col] if col in df_raw.columns else pd.Series(dtype=str)
        empty_str_count = int((raw_series.astype(str).str.strip() == "").sum())
        whitespace_padded_count = int(
            (
                (raw_series.astype(str) != raw_series.astype(str).str.strip())
                & (raw_series.astype(str).str.strip() != "")
            ).sum()
        )

        total_nulls += null_count

        notes: list[str] = []
        if col == primary_key:
            notes.append("primary_key")
            if pk_null_count and pk_null_count > 0:
                notes.append(f"pk_nulls={pk_null_count}")
            if pk_duplicate_count and pk_duplicate_count > 0:
                notes.append(f"pk_duplicates={pk_duplicate_count}")
        if empty_str_count > 0:
            notes.append(f"blank_cells={empty_str_count}")
        if whitespace_padded_count > 0:
            notes.append(f"whitespace_padded={whitespace_padded_count}")
        if schema_status != "OK":
            notes.append(f"schema={schema_status}")

        profile_rows.append(
            {
                "dataset_name": dataset_name,
                "source_file": source_file,
                "row_count": row_count,
                "column_count": col_count,
                "duplicate_row_count": duplicate_row_count,
                "column_name": col,
                "data_type": str(series.dtype),
                "non_null_count": non_null_count,
                "null_count": null_count,
                "null_percentage": null_pct,
                "unique_count": unique_count,
                "empty_string_count": empty_str_count,
                "whitespace_padded_count": whitespace_padded_count,
                "sample_values": _safe_sample_values(series),
                "schema_status": schema_status,
                "notes": "; ".join(notes),
            }
        )

    # If a file has missing required columns, append explicit rows so profiling flags them
    for missing_col in missing_cols:
        profile_rows.append(
            {
                "dataset_name": dataset_name,
                "source_file": source_file,
                "row_count": row_count,
                "column_count": col_count,
                "duplicate_row_count": duplicate_row_count,
                "column_name": missing_col,
                "data_type": "MISSING",
                "non_null_count": 0,
                "null_count": row_count,
                "null_percentage": 100.0 if row_count > 0 else 0.0,
                "unique_count": 0,
                "empty_string_count": 0,
                "whitespace_padded_count": 0,
                "sample_values": "",
                "schema_status": schema_status,
                "notes": "MISSING_REQUIRED_COLUMN",
            }
        )

    summary = {
        "dataset_name": dataset_name,
        "source_file": source_file,
        "row_count": row_count,
        "column_count": col_count,
        "columns": [str(c) for c in df_typed.columns],
        "dtypes": {str(c): str(dt) for c, dt in df_typed.dtypes.items()},
        "total_null_cells": total_nulls,
        "duplicate_row_count": duplicate_row_count,
        "primary_key": primary_key,
        "primary_key_null_count": pk_null_count,
        "primary_key_duplicate_count": pk_duplicate_count,
        "schema_status": schema_status,
        "missing_required_columns": missing_cols,
        "extra_columns": extra_cols,
    }
    return profile_rows, summary


def extract_data(
    config_path: str | Path = DEFAULT_CONFIG_PATH,
    source_dir_override: str | Path | None = None,
    save_outputs: bool = True,
    verbose: bool = True,
) -> tuple[dict[str, pd.DataFrame], pd.DataFrame, dict[str, Any]]:
    """
    Extract all configured source CSV files, profile them, and prepare outputs for Member 2.

    Returns:
        extracted_raw: dict mapping dataset_name -> raw DataFrame (dtype=str, no NA coercion)
        profiling_df: DataFrame of column-level profiling metrics across all sources
        manifest: dict with run metadata, dataset summaries, and schema status
    """
    base_dir = Path(config_path).resolve().parent
    config = load_config(config_path)

    source_dir = (
        Path(source_dir_override).resolve()
        if source_dir_override is not None
        else (base_dir / config["source_dir"]).resolve()
    )
    extracted_dir = (base_dir / config["extracted_dir"]).resolve()
    profiling_report_path = (base_dir / config["profiling_report_path"]).resolve()
    manifest_path = (base_dir / config["manifest_path"]).resolve()

    thresholds = config.get("validation_thresholds", {})
    fail_on_empty = bool(thresholds.get("fail_on_empty_source", True))
    fail_on_missing_col = bool(thresholds.get("fail_on_missing_required_column", True))

    run_id = f"EXT_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:6].upper()}"
    start_time = datetime.now(timezone.utc)

    extracted_raw: dict[str, pd.DataFrame] = {}
    all_profile_rows: list[dict[str, Any]] = []
    dataset_summaries: dict[str, Any] = {}
    errors: list[str] = []

    if save_outputs:
        extracted_dir.mkdir(parents=True, exist_ok=True)
        profiling_report_path.parent.mkdir(parents=True, exist_ok=True)

    for dataset_name, meta in config["sources"].items():
        file_name = meta["file"]
        primary_key = meta["primary_key"]
        required_cols = meta["required_columns"]
        file_path = source_dir / file_name

        if not file_path.exists():
            msg = f"[{dataset_name}] Missing source file: {file_path}"
            errors.append(msg)
            dataset_summaries[dataset_name] = {
                "dataset_name": dataset_name,
                "source_file": str(file_path),
                "schema_status": "FILE_NOT_FOUND",
                "error": msg,
            }
            continue

        try:
            df_typed = pd.read_csv(file_path)
            df_raw = pd.read_csv(file_path, dtype=str, keep_default_na=False)
        except pd.errors.EmptyDataError:
            msg = f"[{dataset_name}] Source file is completely empty (no header): {file_path}"
            errors.append(msg)
            dataset_summaries[dataset_name] = {
                "dataset_name": dataset_name,
                "source_file": str(file_path),
                "row_count": 0,
                "column_count": 0,
                "schema_status": "EMPTY_FILE_NO_HEADER",
                "error": msg,
            }
            continue

        extracted_raw[dataset_name] = df_raw

        profile_rows, summary = profile_dataframe(
            dataset_name=dataset_name,
            source_file=_display_path(file_path, base_dir),
            df_typed=df_typed,
            df_raw=df_raw,
            primary_key=primary_key,
            required_columns=required_cols,
        )
        all_profile_rows.extend(profile_rows)

        if save_outputs:
            output_csv = extracted_dir / f"{dataset_name}_extracted.csv"
            df_raw.to_csv(output_csv, index=False, encoding="utf-8")
            summary["extracted_file"] = _display_path(output_csv, base_dir)

        dataset_summaries[dataset_name] = summary

        if summary["schema_status"] == "MISSING_REQUIRED_COLUMNS" and fail_on_missing_col:
            errors.append(
                f"[{dataset_name}] Missing required columns: {summary['missing_required_columns']}"
            )
        elif summary["schema_status"] == "EMPTY_FILE" and fail_on_empty:
            errors.append(f"[{dataset_name}] Source file contains header only (0 rows).")

        if verbose:
            print("=" * 72)
            print(f"DATASET: {dataset_name} ({file_name})")
            print("-" * 72)
            print(
                f"Rows: {summary['row_count']} | Columns: {summary['column_count']} | "
                f"Duplicate rows: {summary['duplicate_row_count']} | "
                f"Null cells: {summary['total_null_cells']} | "
                f"Schema: {summary['schema_status']}"
            )
            print(
                f"Primary key '{primary_key}': "
                f"nulls={summary['primary_key_null_count']}, "
                f"duplicates={summary['primary_key_duplicate_count']}"
            )
            print("Columns & dtypes:")
            for col, dtype in summary["dtypes"].items():
                nulls = int(df_typed[col].isna().sum())
                print(f"  - {col:<22} dtype={dtype:<10} nulls={nulls}")
            print("Sample records (top 3):")
            print(df_typed.head(3).to_string(index=False))

    profiling_df = pd.DataFrame(all_profile_rows)
    end_time = datetime.now(timezone.utc)
    status = "FAILED" if errors else "SUCCESS"

    manifest: dict[str, Any] = {
        "run_id": run_id,
        "pipeline_name": config.get("pipeline_name"),
        "batch_name": config.get("batch_name"),
        "stage": "extract_and_profile",
        "start_time_utc": start_time.isoformat(),
        "end_time_utc": end_time.isoformat(),
        "duration_seconds": round((end_time - start_time).total_seconds(), 4),
        "status": status,
        "source_dir": _display_path(source_dir, base_dir),
        "extracted_dir": _display_path(extracted_dir, base_dir),
        "profiling_report": _display_path(profiling_report_path, base_dir),
        "datasets": dataset_summaries,
        "errors": errors,
    }

    if save_outputs:
        profiling_df.to_csv(profiling_report_path, index=False, encoding="utf-8")
        manifest_path.parent.mkdir(parents=True, exist_ok=True)
        with manifest_path.open("w", encoding="utf-8") as fh:
            json.dump(manifest, fh, indent=2)

    if verbose:
        print("=" * 72)
        print(f"EXTRACTION RUN ID : {run_id}")
        print(f"STATUS            : {status}")
        print(f"DURATION (s)      : {manifest['duration_seconds']}")
        if save_outputs:
            print(f"PROFILING REPORT  : {profiling_report_path}")
            print(f"EXTRACTED DIR     : {extracted_dir}")
            print(f"MANIFEST          : {manifest_path}")
        if errors:
            print("ERRORS:")
            for err in errors:
                print(f"  ! {err}")
        print("=" * 72)

    return extracted_raw, profiling_df, manifest


def main() -> int:
    parser = argparse.ArgumentParser(
        description="NovaMart ETL - Member 1: Extract and profile source CSV datasets."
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
        help="Optional override path for source CSV directory.",
    )
    parser.add_argument(
        "--no-save",
        action="store_true",
        help="Run extraction and console profiling without writing output files.",
    )
    args = parser.parse_args()

    _, _, manifest = extract_data(
        config_path=args.config,
        source_dir_override=args.source_dir,
        save_outputs=not args.no_save,
        verbose=True,
    )
    return 0 if manifest["status"] == "SUCCESS" else 1


if __name__ == "__main__":
    sys.exit(main())
