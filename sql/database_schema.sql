CREATE DATABASE IF NOT EXISTS NovaMart_ETL_DB;

USE NovaMart_ETL_DB;

-- 1. Customers
CREATE TABLE IF NOT EXISTS customers (
    customer_id VARCHAR(50) PRIMARY KEY,
    customer_name VARCHAR(150) NOT NULL,
    email VARCHAR(255) UNIQUE,
    city VARCHAR(100),
    registration_date DATE
);

-- 2. Products
CREATE TABLE IF NOT EXISTS products (
    product_id VARCHAR(50) PRIMARY KEY,
    product_name VARCHAR(150) NOT NULL,
    category VARCHAR(100),
    standard_price DECIMAL(12,2),
    active_flag VARCHAR(20)
);

-- 3. Stores
CREATE TABLE IF NOT EXISTS stores (
    store_id VARCHAR(50) PRIMARY KEY,
    store_name VARCHAR(150) NOT NULL,
    city VARCHAR(100),
    region VARCHAR(100)
);

-- 4. ETL run log
CREATE TABLE IF NOT EXISTS etl_run_log (
    run_id VARCHAR(36) PRIMARY KEY,
    batch_name VARCHAR(150),
    start_time DATETIME NOT NULL,
    end_time DATETIME,
    status VARCHAR(30) NOT NULL,
    source_count INT DEFAULT 0,
    valid_count INT DEFAULT 0,
    rejected_count INT DEFAULT 0,
    loaded_count INT DEFAULT 0,
    inserted_count INT DEFAULT 0,
    updated_count INT DEFAULT 0,
    error_details TEXT
);

-- 5. Sales
CREATE TABLE IF NOT EXISTS sales (
    order_id VARCHAR(50) PRIMARY KEY,
    order_date DATE NOT NULL,
    customer_id VARCHAR(50) NOT NULL,
    product_id VARCHAR(50) NOT NULL,
    store_id VARCHAR(50) NOT NULL,
    quantity INT NOT NULL,
    unit_price DECIMAL(12,2) NOT NULL,
    discount DECIMAL(12,2) NOT NULL DEFAULT 0,
    gross_amount DECIMAL(14,2) NOT NULL,
    net_sales DECIMAL(14,2) NOT NULL,
    run_id VARCHAR(36) NOT NULL,

    CONSTRAINT fk_sales_customer
        FOREIGN KEY (customer_id)
        REFERENCES customers(customer_id),

    CONSTRAINT fk_sales_product
        FOREIGN KEY (product_id)
        REFERENCES products(product_id),

    CONSTRAINT fk_sales_store
        FOREIGN KEY (store_id)
        REFERENCES stores(store_id),

    CONSTRAINT fk_sales_run
        FOREIGN KEY (run_id)
        REFERENCES etl_run_log(run_id),

    CONSTRAINT chk_quantity CHECK (quantity > 0),
    CONSTRAINT chk_price CHECK (unit_price > 0),
    CONSTRAINT chk_discount CHECK (discount >= 0),
    CONSTRAINT chk_net_sales CHECK (net_sales >= 0)
);

-- 6. Rejected records
CREATE TABLE IF NOT EXISTS rejected_records (
    rejection_id BIGINT AUTO_INCREMENT PRIMARY KEY,
    order_id VARCHAR(50),
    order_date VARCHAR(100),
    customer_id VARCHAR(50),
    product_id VARCHAR(50),
    quantity VARCHAR(100),
    unit_price VARCHAR(100),
    discount VARCHAR(100),
    store_id VARCHAR(50),
    source_row_number INT,
    rejection_reason TEXT NOT NULL,
    validated_at_utc VARCHAR(50),
    run_id VARCHAR(36) NOT NULL,

    UNIQUE KEY uq_rejected_run_row
        (run_id, source_row_number),

    CONSTRAINT fk_rejected_run
        FOREIGN KEY (run_id)
        REFERENCES etl_run_log(run_id)
);

SHOW TABLES;
