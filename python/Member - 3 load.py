import uuid
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from db_connection import get_connection


PROJECT_ROOT = Path(__file__).resolve().parent.parent

DATA_PATH = PROJECT_ROOT / "data" / "transformed"

CUSTOMERS_FILE = DATA_PATH / "customers_clean.csv"
PRODUCTS_FILE = DATA_PATH / "products_clean.csv"
STORES_FILE = DATA_PATH / "stores_clean.csv"

SALES_FILE = PROJECT_ROOT / "valid_sales.csv"
REJECTED_FILE = PROJECT_ROOT / "rejected_records.csv"


def read_csv(file_path):
    return pd.read_csv(
        file_path,
        dtype=str
    ).where(lambda df: df.notna(), None)


def load_customers(cursor, df):
    query = """
        INSERT INTO customers
        (customer_id, customer_name, email, city, registration_date)
        VALUES (%s, %s, %s, %s, %s)
        ON DUPLICATE KEY UPDATE
            customer_name = VALUES(customer_name),
            email = VALUES(email),
            city = VALUES(city),
            registration_date = VALUES(registration_date)
    """

    columns = [
        "customer_id", "customer_name", "email",
        "city", "registration_date"
    ]

    cursor.executemany(
        query,
        [tuple(row) for row in df[columns].itertuples(
            index=False, name=None
        )]
    )


def load_products(cursor, df):
    query = """
        INSERT INTO products
        (product_id, product_name, category,
         standard_price, active_flag)
        VALUES (%s, %s, %s, %s, %s)
        ON DUPLICATE KEY UPDATE
            product_name = VALUES(product_name),
            category = VALUES(category),
            standard_price = VALUES(standard_price),
            active_flag = VALUES(active_flag)
    """

    columns = [
        "product_id", "product_name", "category",
        "standard_price", "active_flag"
    ]

    cursor.executemany(
        query,
        [tuple(row) for row in df[columns].itertuples(
            index=False, name=None
        )]
    )


def load_stores(cursor, df):
    query = """
        INSERT INTO stores
        (store_id, store_name, city, region)
        VALUES (%s, %s, %s, %s)
        ON DUPLICATE KEY UPDATE
            store_name = VALUES(store_name),
            city = VALUES(city),
            region = VALUES(region)
    """

    columns = [
        "store_id", "store_name", "city", "region"
    ]

    cursor.executemany(
        query,
        [tuple(row) for row in df[columns].itertuples(
            index=False, name=None
        )]
    )


def load_sales(cursor, df, run_id):
    query = """
        INSERT INTO sales
        (order_id, order_date, customer_id,
         product_id, store_id, quantity,
         unit_price, discount, gross_amount,
         net_sales, run_id)
        VALUES (%s, %s, %s, %s, %s,
                %s, %s, %s, %s, %s, %s)
        ON DUPLICATE KEY UPDATE
            order_date = VALUES(order_date),
            customer_id = VALUES(customer_id),
            product_id = VALUES(product_id),
            store_id = VALUES(store_id),
            quantity = VALUES(quantity),
            unit_price = VALUES(unit_price),
            discount = VALUES(discount),
            gross_amount = VALUES(gross_amount),
            net_sales = VALUES(net_sales),
            run_id = VALUES(run_id)
    """

    columns = [
        "order_id", "order_date", "customer_id",
        "product_id", "store_id", "quantity",
        "unit_price", "discount", "gross_amount",
        "net_sales"
    ]

    cursor.execute("SELECT order_id FROM sales")

    existing_ids = {
        row[0] for row in cursor.fetchall()
    }

    order_ids = set(df["order_id"])

    if df["order_id"].duplicated().any():
        raise ValueError("Duplicate order IDs in valid_sales.csv")

    inserted = len(order_ids - existing_ids)
    updated = len(order_ids & existing_ids)

    records = [
        tuple(row) + (run_id,)
        for row in df[columns].itertuples(
            index=False, name=None
        )
    ]

    if records:
        cursor.executemany(query, records)

    return inserted, updated


def load_rejected(cursor, df, run_id):
    query = """
        INSERT INTO rejected_records
        (order_id, order_date, customer_id,
         product_id, quantity, unit_price,
         discount, store_id, source_row_number,
         rejection_reason, validated_at_utc,
         run_id)
        VALUES (%s, %s, %s, %s, %s, %s,
                %s, %s, %s, %s, %s, %s)
    """

    columns = [
        "order_id", "order_date", "customer_id",
        "product_id", "quantity", "unit_price",
        "discount", "store_id", "source_row_number",
        "rejection_reason", "validated_at_utc"
    ]

    records = [
        tuple(row) + (run_id,)
        for row in df[columns].itertuples(
            index=False, name=None
        )
    ]

    if records:
        cursor.executemany(query, records)


def load_data():
    run_id = str(uuid.uuid4())
    batch_name = SALES_FILE.name

    start_time = datetime.now(timezone.utc).replace(
        tzinfo=None
    )

    source_count = 0
    valid_count = 0
    rejected_count = 0
    inserted_count = 0
    updated_count = 0

    connection = None
    cursor = None

    print("Run ID:", run_id)
    print("Starting ETL loading process...")

    try:
        # Extract processed files
        customers = read_csv(CUSTOMERS_FILE)
        products = read_csv(PRODUCTS_FILE)
        stores = read_csv(STORES_FILE)
        sales = read_csv(SALES_FILE)
        rejected = read_csv(REJECTED_FILE)

        valid_count = len(sales)
        rejected_count = len(rejected)

        # Count of sales records presented by Member 2
        source_count = valid_count + rejected_count

        connection = get_connection()
        cursor = connection.cursor()

        # Create and commit the audit record separately
        cursor.execute(
            """
            INSERT INTO etl_run_log
            (run_id, batch_name, start_time, status,
             source_count, valid_count, rejected_count)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            """,
            (
                run_id, batch_name, start_time, "running",
                source_count, valid_count, rejected_count
            )
        )

        connection.commit()
        connection.start_transaction()

        # Load master data
        load_customers(cursor, customers)
        load_products(cursor, products)
        load_stores(cursor, stores)

        # Load sales and rejected records
        inserted_count, updated_count = load_sales(
            cursor, sales, run_id
        )

        load_rejected(cursor, rejected, run_id)

        loaded_count = inserted_count + updated_count

        status = (
            "success"
            if loaded_count == valid_count
            else "partial_success"
        )

        end_time = datetime.now(timezone.utc).replace(
            tzinfo=None
        )

        cursor.execute(
            """
            UPDATE etl_run_log
            SET end_time = %s,
                status = %s,
                loaded_count = %s,
                inserted_count = %s,
                updated_count = %s
            WHERE run_id = %s
            """,
            (
                end_time, status, loaded_count,
                inserted_count, updated_count, run_id
            )
        )

        connection.commit()

        print("\nETL loading completed successfully!")
        print("Customers processed:", len(customers))
        print("Products processed:", len(products))
        print("Stores processed:", len(stores))
        print("Source sales records:", source_count)
        print("Valid records:", valid_count)
        print("Rejected records:", rejected_count)
        print("New sales inserted:", inserted_count)
        print("Existing sales updated:", updated_count)
        print("Status:", status)

    except Exception as error:
        print("\nETL loading failed!")
        print("Error:", error)

        if connection is not None and connection.is_connected():
            connection.rollback()

            try:
                cursor.execute(
                    """
                    UPDATE etl_run_log
                    SET end_time = %s,
                        status = %s,
                        error_details = %s
                    WHERE run_id = %s
                    """,
                    (
                        datetime.now(timezone.utc).replace(
                            tzinfo=None
                        ),
                        "failed",
                        str(error),
                        run_id
                    )
                )

                connection.commit()

            except Exception as log_error:
                print("Could not save failure log:", log_error)

        return False

    finally:
        if cursor is not None:
            cursor.close()

        if connection is not None and connection.is_connected():
            connection.close()

    return True


if __name__ == "__main__":
    if not load_data():
        raise SystemExit(1)
