# Member 2 → Member 3 Handover Notes (NovaMart ETL Pipeline)

**From:** Member 2 – Data Validation & Transformation (Tanya, Data Engineer 2)  
**To:** Member 3 – MySQL Database & ETL Loading (Anand, Data Engineer 3)  
**Batch Name:** `batch_2026_12_24`

---

## 1. Deliverables Produced

| Deliverable | Path | Description |
|---|---|---|
| Validation Module | [validate.py](validate.py) | Reusable `validate_sales_data()` & `run_validation()` functions + CLI |
| Transformation Module | [transform.py](transform.py) | Reusable `transform_sales()`, `transform_customers()`, `transform_products()`, `transform_stores()`, `run_transformation()` + CLI |
| Valid Sales Dataset | [valid_sales.csv](valid_sales.csv) | 35 validated, standardised, and enriched sales rows (ready for `sales` table) |
| Rejected Records Dataset | [rejected_records.csv](rejected_records.csv) | 15 rejected sales rows with `source_row_number`, `rejection_reason`, and `validated_at_utc` |
| Cleaned Customers Master | [customers_clean.csv](data/transformed/customers_clean.csv) | 40 standardised customer rows (trimmed & title-cased `city`, lowercase `email`) |
| Cleaned Products Master | [products_clean.csv](data/transformed/products_clean.csv) | 35 standardised product rows (trimmed & title-cased `category`, uppercase `active_flag`) |
| Cleaned Stores Master | [stores_clean.csv](data/transformed/stores_clean.csv) | 32 standardised store rows (2 online channels + 30 physical stores) |
| Validation & Transform Summary | [validation_summary.json](data/transformed/validation_summary.json) | Run ID, row counts, rejection rate, reason breakdown, and financial totals |

---

## 2. How Member 3 Can Consume Member 2's Output

### Option A — Read CSV files directly in `load.py` (Recommended for decoupled runs)
- **Master tables (load first for FK integrity):**
  - `data/transformed/customers_clean.csv` → `customers`
  - `data/transformed/products_clean.csv` → `products`
  - `data/transformed/stores_clean.csv` → `stores`
- **Fact & audit tables:**
  - `valid_sales.csv` → `sales`
  - `rejected_records.csv` → `rejected_records`
- **Run metadata / counts for `etl_run_log`:**
  - `data/transformed/validation_summary.json`

### Option B — Import `run_transformation()` directly in `load.py`
```python
from transform import run_transformation

transformed_dfs, rejected_df, summary = run_transformation(
    save_outputs=True,
    verbose=False,
)
sales_df = transformed_dfs["sales"]
customers_df = transformed_dfs["customers"]
products_df = transformed_dfs["products"]
stores_df = transformed_dfs["stores"]
```

---

## 3. Recommended Load Order & MySQL Schema Mapping

Load parent/dimension tables **before** `sales` so foreign key constraints pass cleanly:
1. `customers` (40 rows)
2. `products` (35 rows — includes 3 inactive `N` products so FK history stays intact)
3. `stores` (32 rows)
4. `sales` (35 rows — all FKs verified against active products, valid customers, and valid stores)
5. `rejected_records` (15 rows — no FK constraints; stores raw rejected values for audit)
6. `etl_run_log` (log run ID, timestamps, counts, and status)

### Column Schemas & Suggested MySQL Types

#### `customers` (`data/transformed/customers_clean.csv`)
| Column | Source Type | Suggested MySQL Type | Notes |
|---|---|---|---|
| `customer_id` | string | `VARCHAR(20) PRIMARY KEY` | Unique, trimmed, uppercase |
| `customer_name` | string | `VARCHAR(100) NOT NULL` | Trimmed |
| `email` | string | `VARCHAR(150) NULL` | Lowercase; `CUST035` has blank email → convert `""` to `NULL` |
| `city` | string | `VARCHAR(60) NOT NULL` | Trimmed & title-cased (`"  pune  "` → `"Pune"`) |
| `registration_date` | date string | `DATE NOT NULL` | ISO `YYYY-MM-DD` |

#### `products` (`data/transformed/products_clean.csv`)
| Column | Source Type | Suggested MySQL Type | Notes |
|---|---|---|---|
| `product_id` | string | `VARCHAR(20) PRIMARY KEY` | Unique, trimmed, uppercase |
| `product_name` | string | `VARCHAR(120) NOT NULL` | Trimmed |
| `category` | string | `VARCHAR(60) NOT NULL` | Trimmed & title-cased (`"groceries"` → `"Groceries"`) |
| `standard_price` | float | `DECIMAL(10, 2) NOT NULL` | Rounded to 2 decimal places |
| `active_flag` | string | `CHAR(1) NOT NULL` | `'Y'` (32 rows) or `'N'` (3 rows: `PROD033`–`PROD035`) |

#### `stores` (`data/transformed/stores_clean.csv`)
| Column | Source Type | Suggested MySQL Type | Notes |
|---|---|---|---|
| `store_id` | string | `VARCHAR(20) PRIMARY KEY` | Unique, trimmed, uppercase |
| `store_name` | string | `VARCHAR(120) NOT NULL` | Trimmed |
| `city` | string | `VARCHAR(60) NOT NULL` | Trimmed & title-cased |
| `region` | string | `VARCHAR(40) NOT NULL` | Trimmed & title-cased |

#### `sales` (`valid_sales.csv`)
| Column | Source Type | Suggested MySQL Type | Notes |
|---|---|---|---|
| `order_id` | string | `VARCHAR(20) PRIMARY KEY` (or `UNIQUE NOT NULL`) | All 35 values unique & non-null |
| `order_date` | date string | `DATE NOT NULL` | ISO `YYYY-MM-DD`, calendar-validated |
| `customer_id` | string | `VARCHAR(20) NOT NULL` | FK → `customers(customer_id)` |
| `product_id` | string | `VARCHAR(20) NOT NULL` | FK → `products(product_id)` (active `'Y'` only) |
| `store_id` | string | `VARCHAR(20) NOT NULL` | FK → `stores(store_id)` |
| `quantity` | int | `INT NOT NULL` | Positive integer (`> 0`) |
| `unit_price` | float | `DECIMAL(10, 2) NOT NULL` | Positive (`> 0`) |
| `discount` | float | `DECIMAL(10, 2) NOT NULL` | Non-negative (`>= 0`) and `<= gross_amount` |
| `gross_amount` | float | `DECIMAL(12, 2) NOT NULL` | `round(quantity * unit_price, 2)` |
| `net_sales` | float | `DECIMAL(12, 2) NOT NULL` | `round(gross_amount - discount, 2)` |

#### `rejected_records` (`rejected_records.csv`)
| Column | Source Type | Suggested MySQL Type | Notes |
|---|---|---|---|
| `id` | auto | `INT AUTO_INCREMENT PRIMARY KEY` | Surrogate key (no unique constraint on `order_id`) |
| `order_id` | string | `VARCHAR(50) NULL` | May be blank (`""`) or duplicated |
| `order_date` | string | `VARCHAR(50) NULL` | Keep as `VARCHAR` (contains invalid `'2026-02-30'` & blanks) |
| `customer_id` | string | `VARCHAR(50) NULL` | Keep as `VARCHAR` (contains `'CUST999'`) |
| `product_id` | string | `VARCHAR(50) NULL` | Keep as `VARCHAR` (contains `'PROD999'`, `'PROD033'`) |
| `quantity` | string | `VARCHAR(50) NULL` | Keep as `VARCHAR` (contains `'three'`, `'-2'`, `'1.5'`) |
| `unit_price` | string | `VARCHAR(50) NULL` | Keep as `VARCHAR` (contains `'-499.00'`) |
| `discount` | string | `VARCHAR(50) NULL` | Keep as `VARCHAR` (contains `'-50.00'`, `'950.00'`) |
| `store_id` | string | `VARCHAR(50) NULL` | Keep as `VARCHAR` (contains `'STR999'`) |
| `source_row_number` | int | `INT NULL` | 1-based row number in source CSV (including header) |
| `rejection_reason` | string | `VARCHAR(500) NOT NULL` | Semicolon-separated failure codes/details |
| `validated_at_utc` | timestamp | `VARCHAR(40) NULL` | ISO UTC timestamp from validation run |

---

## 4. Verification Snapshot (Batch `batch_2026_12_24`)

| Metric | Value |
|---|---:|
| Validation Run ID | `VAL_20261224_040820_444263` |
| Status | `SUCCESS` |
| Total Source Sales Rows | `50` |
| Valid Sales Rows | `35` |
| Rejected Sales Rows | `15` (`30.0%`, threshold `35.0%`) |
| Total `gross_amount` (valid) | `66,334.00` |
| Total `discount` (valid) | `3,653.00` |
| Total `net_sales` (valid) | `62,681.00` |
| Clean Customers / Products / Stores | `40` / `35` / `32` |

### Rejected Rows Breakdown (15 total)
- `MISSING_ORDER_ID`: 1
- `DUPLICATE_ORDER_ID_EXACT`: 1 (`ORD1005`)
- `DUPLICATE_ORDER_ID_CONFLICT`: 1 (`ORD1012`)
- `INVALID_CUSTOMER_REF`: 1 (`ORD1036`, `CUST999`)
- `INVALID_PRODUCT_REF`: 1 (`ORD1037`, `PROD999`)
- `INACTIVE_PRODUCT`: 1 (`ORD1038`, `PROD033`)
- `INVALID_STORE_REF`: 1 (`ORD1039`, `STR999`)
- `NON_NUMERIC_QUANTITY`: 1 (`ORD1040`, `three`)
- `INVALID_QUANTITY`: 1 (`ORD1041`, `-2`)
- `FRACTIONAL_QUANTITY`: 1 (`ORD1042`, `1.5`)
- `INVALID_UNIT_PRICE`: 1 (`ORD1043`, `-499.00`)
- `NEGATIVE_DISCOUNT`: 1 (`ORD1044`, `-50.00`)
- `DISCOUNT_EXCEEDS_GROSS_AMOUNT`: 1 (`ORD1045`, `discount=950.00, gross=799.00`)
- `INVALID_ORDER_DATE`: 1 (`ORD1046`, `2026-02-30`)
- `MISSING_ORDER_DATE`: 1 (`ORD1047`, blank)

---

## 5. Useful Notes for Member 3
- **Idempotency / Safe reruns:** Use `INSERT ... ON DUPLICATE KEY UPDATE` or `INSERT IGNORE` on `order_id` (and PKs of master tables) so rerunning `load.py` never creates duplicates.
- **Database config:** Connection placeholders already live in [config.json](config.json) under `"database"` (`NovaMart_ETL_DB`). Prefer reading credentials from environment variables or a `.env` file (already in `.gitignore`) instead of committing real passwords.
- **Re-running Member 2:**
  - `python validate.py` — Runs validation only and updates `rejected_records.csv` + `validation_summary.json`.
  - `python transform.py` — Runs validation + transformation and regenerates all Member 2 outputs.
  - Add `--run-extract` to run Member 1's `extract_data()` in memory instead of reading `data/extracted/`.
  - Add `--no-save` for a dry-run check without writing files.
