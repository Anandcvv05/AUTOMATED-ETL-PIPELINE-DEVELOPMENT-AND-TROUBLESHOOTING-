USE NovaMart_ETL_DB;

-- Total records
SELECT COUNT(*) AS total_sales FROM sales;

-- Duplicate order verification
SELECT
    order_id,
    COUNT(*) AS duplicate_count
FROM sales
GROUP BY order_id
HAVING COUNT(*) > 1;

-- Loaded master records
SELECT COUNT(*) AS total_customers FROM customers;
SELECT COUNT(*) AS total_products FROM products;
SELECT COUNT(*) AS total_stores FROM stores;

-- Rejected records
SELECT COUNT(*) AS total_rejected
FROM rejected_records;

-- Pipeline run history
SELECT *
FROM etl_run_log
ORDER BY start_time DESC;

-- Total revenue
SELECT SUM(net_sales) AS total_net_sales
FROM sales;
