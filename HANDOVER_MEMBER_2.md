# Member 1 → Member 2 Handover Notes (NovaMart ETL Pipeline)

**From:** Member 1 – Data Extraction & Source Profiling (Data Engineer 1)  
**To:** Member 2 – Data Validation & Transformation (Data Engineer 2)  
**Batch Name:** `batch_2026_12_24`

---

## 1. Deliverables Produced

| Deliverable | Path | Description |
|---|---|---|
| Source CSV: Sales Orders | [sales_orders.csv](data/raw/sales_orders.csv) | 50 rows, 8 columns (35 valid + 15 intentionally defective rows for validation testing) |
| Source CSV: Customers | [customers.csv](data/raw/customers.csv) | 40 rows, 5 columns |
| Source CSV: Products | [products.csv](data/raw/products.csv) | 35 rows, 5 columns (32 active `Y`, 3 inactive `N`) |
| Source CSV: Stores | [stores.csv](data/raw/stores.csv) | 32 rows, 4 columns (2 online channels + 30 physical stores) |
| Extraction Module | [extract.py](extract.py) | Reusable `extract_data()` & `profile_dataframe()` functions + CLI |
| Pipeline Config | [config.json](config.json) | Central paths, required schemas, validation thresholds, and DB placeholders |
| Profiling Report | [profiling_report.csv](profiling_report.csv) | Column-level profiling metrics across all 4 datasets |
| Extracted Datasets | `data/extracted/*_extracted.csv` | Raw passthrough copies (no unintended float/NaN coercion) ready for Member 2 |
| Extraction Manifest | [extraction_manifest.json](data/extracted/extraction_manifest.json) | Run ID, timestamps, duration, row counts, duplicate counts, schema status |

---

## 2. How Member 2 Can Consume Member 1's Output

### Option A — Import `extract_data()` directly in `validate.py` / pipeline
```python
from extract import extract_data

extracted_dfs, profiling_df, manifest = extract_data(save_outputs=True, verbose=False)
sales_df = extracted_dfs["sales_orders"]
customers_df = extracted_dfs["customers"]
products_df = extracted_dfs["products"]
stores_df = extracted_dfs["stores"]
```
> Note: `extracted_dfs` contains raw string DataFrames (`dtype=str`, `keep_default_na=False`), so integer IDs, blank cells, and invalid values like `'three'` or `'2026-02-30'` arrive intact for your validation rules.

### Option B — Read extracted CSV files from `data/extracted/`
- `data/extracted/sales_orders_extracted.csv`
- `data/extracted/customers_extracted.csv`
- `data/extracted/products_extracted.csv`
- `data/extracted/stores_extracted.csv`

---

## 3. Source Profiling Snapshot

| Dataset | Rows | Cols | Full Duplicate Rows | PK Nulls | PK Duplicates | Null Cells | Schema Status |
|---|---:|---:|---:|---:|---:|---:|---|
| `sales_orders` | 50 | 8 | 1 | 1 | 2 | 2 | `OK` |
| `customers` | 40 | 5 | 0 | 0 | 0 | 1 | `OK` |
| `products` | 35 | 5 | 0 | 0 | 0 | 0 | `OK` |
| `stores` | 32 | 4 | 0 | 0 | 0 | 0 | `OK` |

> Key observation: `sales_orders.quantity` was inferred as `object` by Pandas because of non-numeric text (`three`).

---

## 4. Known Data Quality Issues Included for Member 2 Validation

### `sales_orders.csv` (50 rows → expected **35 valid**, **15 rejected**)
1. **Missing `order_id`** — row with empty `order_id` (`CUST035`, `PROD002`, `STR005`)
2. **Exact duplicate `order_id`** — `ORD1005` repeated identically
3. **Conflicting duplicate `order_id`** — `ORD1012` repeated with different `order_date` / `quantity` / `discount`
4. **Unknown `customer_id`** — `ORD1036` (`CUST999`)
5. **Unknown `product_id` (INC-04)** — `ORD1037` (`PROD999`)
6. **Inactive `product_id`** — `ORD1038` (`PROD033`, `active_flag = N`)
7. **Unknown `store_id`** — `ORD1039` (`STR999`)
8. **Non-numeric `quantity` (INC-02)** — `ORD1040` (`three`)
9. **Negative `quantity`** — `ORD1041` (`-2`)
10. **Fractional `quantity`** — `ORD1042` (`1.5`)
11. **Negative `unit_price`** — `ORD1043` (`-499.00`)
12. **Negative `discount`** — `ORD1044` (`-50.00`)
13. **Discount > gross amount** — `ORD1045` (`qty=1, unit_price=799.00, discount=950.00`)
14. **Invalid calendar `order_date` (INC-08)** — `ORD1046` (`2026-02-30`)
15. **Missing `order_date` (INC-08)** — `ORD1047` (blank)

### Master Data Standardisation Notes
- `customers.csv`: `CUST035` has a blank `email` and `city = "  pune  "`; `CUST036` has `city = "hyderabad"`. Trim and title-case `city` during transformation.
- `products.csv`: `PROD031` has `category = "groceries"`; `PROD032` has `category = "  electronics "`; `PROD033`–`PROD035` have `active_flag = "N"`. Trim and title-case `category`.
- `stores.csv`: Clean (`STR001`–`STR002` are online channels with `city = Online`, `region = National`).

---

## 5. Notes on Schema & Incident Handling in `extract.py`
- Run `python extract.py` to regenerate `profiling_report.csv`, `data/extracted/*_extracted.csv`, and `data/extracted/extraction_manifest.json`.
- Use `--source-dir <path>` to test alternate batches or failure-injection folders (e.g., INC-01 missing column, INC-09 empty file) without overwriting `data/raw/`.
- Use `--no-save` for dry-run inspection.
- `extract.py` returns exit code `1` and logs clear errors in `extraction_manifest.json` when a required column is missing or a source file is empty.
