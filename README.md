# NovaMart Automated ETL Pipeline

Automated ETL pipeline development and troubleshooting project for **NovaMart**. This repository currently contains **Member 1 (Data Extraction & Source Profiling)** and **Member 2 (Data Validation & Transformation)** deliverables, ready for Member 3 (MySQL loading).

---

## Team & Module Status

| Member | Name | Module | Status |
|---|---|---|---|
| Member 1 | Jabi | Data Extraction & Source Profiling | Completed |
| Member 2 | Tanya | Data Validation & Transformation | Completed |
| Member 3 | Anand | MySQL Database & ETL Loading | Completed |
| Member 4 | Lokeshwar | Monitoring, Reconciliation & Reporting | Pending |

---

## Pipeline Flow (Implemented So Far)

```mermaid
flowchart LR
    A["data/raw/*.csv<br/>(4 source CSVs)"] --> B["extract.py<br/>(Member 1)"]
    B --> C["profiling_report.csv<br/>data/extracted/*_extracted.csv<br/>extraction_manifest.json"]
    C --> D["validate.py<br/>(Member 2)"]
    D --> E["rejected_records.csv<br/>(15 rejected + reasons)"]
    D --> F["transform.py<br/>(Member 2)"]
    F --> G["valid_sales.csv (35 rows)<br/>data/transformed/*_clean.csv<br/>validation_summary.json"]
    G --> H["Member 3: MySQL Loading<br/>(Next Stage)"]
```

---

## Repository Structure (Up to Member 2)

```text
.
├── config.json                        # Central pipeline paths, schemas & validation thresholds
├── extract.py                         # Member 1: Source extraction & profiling
├── profiling_report.csv               # Member 1: Column-level profiling metrics
├── HANDOVER_MEMBER_2.md               # Member 1 → Member 2 handover notes
├── validate.py                        # Member 2: Validation & rejection logging
├── transform.py                       # Member 2: Standardisation & derived calculations
├── valid_sales.csv                    # Member 2: 35 cleaned & transformed sales rows
├── rejected_records.csv               # Member 2: 15 rejected rows with rejection reasons
├── HANDOVER_MEMBER_3.md               # Member 2 → Member 3 handover notes
└── data/
    ├── raw/                           # Source CSVs (customers, products, stores, sales_orders)
    ├── extracted/                     # Raw extracted copies + extraction_manifest.json
    └── transformed/                   # Cleaned master CSVs + validation_summary.json
```

---

## Prerequisites

- Python **3.10+**
- `pandas` (`pip install pandas`)

---

## How to Run

### 1. Member 1 – Extract & Profile
```bash
python extract.py
```
Outputs: `profiling_report.csv`, `data/extracted/*_extracted.csv`, and `data/extracted/extraction_manifest.json`.

### 2. Member 2 – Validate Only
```bash
python validate.py
```
Optional flags:
- `--run-extract`: invoke `extract.extract_data()` in memory instead of reading `data/extracted/`.
- `--no-save`: dry run without writing output files.

### 3. Member 2 – Validate & Transform (End-to-End)
```bash
python transform.py
```
Outputs:
- `valid_sales.csv`
- `rejected_records.csv`
- `data/transformed/customers_clean.csv`
- `data/transformed/products_clean.csv`
- `data/transformed/stores_clean.csv`
- `data/transformed/validation_summary.json`

---

## Member 2 Validation Rules

Every sales record is evaluated against all rules, and **all** failing reasons are recorded in `rejection_reason` (semicolon-separated):

1. **Order ID**: Must be present (`MISSING_ORDER_ID`) and unique (`DUPLICATE_ORDER_ID_EXACT`, `DUPLICATE_ORDER_ID_CONFLICT`).
2. **Order Date**: Must be present (`MISSING_ORDER_DATE`) and a valid calendar date in `YYYY-MM-DD` format (`INVALID_ORDER_DATE`).
3. **Customer Reference**: Must exist in `customers.csv` (`INVALID_CUSTOMER_REF`).
4. **Product Reference**: Must exist in `products.csv` (`INVALID_PRODUCT_REF`) and have `active_flag = Y` (`INACTIVE_PRODUCT`).
5. **Store Reference**: Must exist in `stores.csv` (`INVALID_STORE_REF`).
6. **Quantity**: Must be numeric (`NON_NUMERIC_QUANTITY`), an integer (`FRACTIONAL_QUANTITY`), and `> 0` (`INVALID_QUANTITY`).
7. **Unit Price**: Must be numeric (`NON_NUMERIC_UNIT_PRICE`) and `> 0` (`INVALID_UNIT_PRICE`).
8. **Discount**: Must be numeric (`NON_NUMERIC_DISCOUNT`), `>= 0` (`NEGATIVE_DISCOUNT`), and `<= quantity * unit_price` (`DISCOUNT_EXCEEDS_GROSS_AMOUNT`).

### Transformation Steps
- Standardises column names to lowercase `snake_case`.
- Trims whitespace and normalises casing (`customers.city`, `products.category`, `customers.email`, IDs, `active_flag`).
- Casts `quantity` to integer, `unit_price`/`discount` to 2-decimal floats, and dates to ISO `YYYY-MM-DD`.
- Computes:
  - `gross_amount = round(quantity * unit_price, 2)`
  - `net_sales = round(gross_amount - discount, 2)`

---

## Current Batch Results (`batch_2026_12_24`)

### Source Extraction (Member 1)
| Dataset | Rows | Columns | Schema Status |
|---|---:|---:|---|
| `sales_orders` | 50 | 8 | `OK` |
| `customers` | 40 | 5 | `OK` |
| `products` | 35 | 5 | `OK` |
| `stores` | 32 | 4 | `OK` |

### Validation & Transformation (Member 2)
| Metric | Value |
|---|---:|
| Source Sales Rows | 50 |
| Valid Sales Rows | 35 |
| Rejected Sales Rows | 15 (30.0%) |
| Total `gross_amount` (valid) | 66,334.00 |
| Total `discount` (valid) | 3,653.00 |
| Total `net_sales` (valid) | 62,681.00 |

---

## Handover Documentation

- [HANDOVER_MEMBER_2.md](HANDOVER_MEMBER_2.md) — Member 1 → Member 2 handover notes
- [HANDOVER_MEMBER_3.md](HANDOVER_MEMBER_3.md) — Member 2 → Member 3 handover notes (MySQL table mappings, load order, and consumption options)

## Member 3 – MySQL Data Loading & ETL Engineer

### 1. Objective

Develop a reliable MySQL data loading system for the NovaMart automated ETL pipeline, ensuring data integrity, duplicate prevention, rejected-record storage, execution logging and safe pipeline reruns.

### 2. Responsibilities

- Create the `NovaMart_ETL_DB` database.
- Design and create required MySQL tables.
- Establish Python-to-MySQL connectivity.
- Load cleaned and validated datasets.
- Prevent duplicate records during repeated executions.
- Store rejected records for investigation.
- Maintain ETL execution logs.
- Verify database loading and pipeline rerun behavior.

### 3. Database Architecture

The following tables were created:

| Table | Purpose |
|---|---|
| customers | Stores cleaned customer information |
| products | Stores cleaned product information |
| stores | Stores cleaned store information |
| sales | Stores validated sales transactions |
| rejected_records | Stores rejected transactions and rejection reasons |
| etl_run_log | Tracks pipeline execution and record counts |

Primary keys and foreign keys were implemented to maintain data integrity and relationships between tables.

### 4. Technologies Used

- Python
- Pandas
- MySQL Server
- MySQL Workbench
- MySQL Connector for Python
- Python-dotenv
- Visual Studio Code
- Git and GitHub

### 5. Files Developed

| File | Description |
|---|---|
| `python/db_connection.py` | Establishes MySQL database connectivity |
| `python/load.py` | Loads datasets into MySQL and maintains execution logs |
| `sql/database_schema.sql` | Creates the database and required tables |
| `sql/verification_queries.sql` | Contains database verification queries |
| `requirements.txt` | Contains required Python dependencies |

### 6. Data Loading Process

The data loading process performs the following operations:

1. Establishes a connection to MySQL.
2. Generates a unique ETL run ID.
3. Reads cleaned customer, product and store datasets.
4. Loads master data into MySQL.
5. Loads validated sales transactions.
6. Stores rejected transactions with rejection reasons.
7. Prevents duplicate sales records using upsert operations.
8. Records execution statistics in the ETL run log.
9. Commits successful transactions or rolls back failed transactions.

### 7. Execution Results

| Metric | First Execution | Second Execution |
|---|---:|---:|
| Source records | 50 | 50 |
| Valid records | 35 | 35 |
| Rejected records | 15 | 15 |
| Sales records inserted | 35 | 0 |
| Sales records updated | 0 | 35 |
| Execution status | SUCCESS | SUCCESS |

### 8. Duplicate Prevention

Duplicate prevention was implemented using primary keys and MySQL upsert operations.

When the pipeline is executed again, existing sales records are updated instead of creating duplicate entries.

A SQL verification query was executed to check duplicate order IDs.

**Result:** No duplicate sales records were found.

### 9. ETL Run Logging

The `etl_run_log` table maintains:

- Unique run ID
- Execution start and end time
- Source record count
- Valid record count
- Rejected record count
- Inserted record count
- Updated record count
- Execution status
- Error information

### 10. Challenges Faced and Solutions

| Challenge | Solution |
|---|---|
| Establishing Python-to-MySQL connectivity | Used MySQL Connector and environment variables |
| Preventing duplicate sales records | Implemented primary keys and upsert operations |
| Maintaining relationships between tables | Applied primary and foreign key constraints |
| Tracking multiple pipeline executions | Created ETL run logging with unique run IDs |
| Handling loading failures | Implemented transaction commit and rollback |

### 11. How to Execute

**Install dependencies:**

```bash
pip install -r requirements.txt
```

**Configure database credentials:**

Create a `.env` file locally with your MySQL connection details. Do not upload this file to GitHub.

**Create the database and tables:**

Execute `sql/database_schema.sql` in MySQL Workbench.

**Test database connectivity:**

```bash
python python/db_connection.py
```

**Execute data loading:**

```bash
python python/load.py
```

**Verify results:**

Execute the queries in `sql/verification_queries.sql`.

### 12. Key Learnings

- Python-to-MySQL integration.
- Relational database design.
- Primary and foreign key implementation.
- Duplicate prevention and idempotent loading.
- ETL execution logging.
- Transaction management.
- Database verification and troubleshooting.

### 13. Handover to Member 4

The cleaned datasets have been successfully loaded into the MySQL database.

Member 4 can proceed with:

- SQL-based business analysis.
- Data quality verification.
- ETL execution monitoring.
- Sales reporting and KPI calculations.
- Dashboard development and final reporting.
