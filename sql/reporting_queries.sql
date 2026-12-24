-- =============================================================================
-- Member 4 - MySQL 8.0 Reporting Queries (NovaMart_ETL_DB)
-- Uses the actual schema defined in sql/database_schema.sql:
--   customers, products, stores, sales, rejected_records, etl_run_log
--
-- Usage in MySQL Workbench / CLI:
--   Execute the script from top to bottom. By default, @selected_run_id is
--   automatically initialized to the most recent run in etl_run_log.
--   Override @selected_run_id with any specific UUID to inspect another run.
-- =============================================================================

USE NovaMart_ETL_DB;

-- Select the target run_id for Report 1 (defaults to latest run if unset)
SET @selected_run_id = COALESCE(
    @selected_run_id,
    (SELECT run_id FROM etl_run_log ORDER BY start_time DESC LIMIT 1)
);

-- REPORT 1: Total orders and net sales for a selected run_id
SELECT
    COALESCE(@selected_run_id, '') AS run_id,
    COUNT(s.order_id) AS total_orders,
    COALESCE(SUM(s.quantity), 0) AS total_units_sold,
    COALESCE(SUM(s.gross_amount), 0.00) AS total_gross_amount,
    COALESCE(SUM(s.discount), 0.00) AS total_discount,
    COALESCE(SUM(s.net_sales), 0.00) AS total_net_sales
FROM sales s
WHERE s.run_id = @selected_run_id;

-- REPORT 2: Daily net sales grouped by order_date
SELECT
    s.order_date,
    COUNT(s.order_id) AS total_orders,
    SUM(s.quantity) AS total_units_sold,
    SUM(s.gross_amount) AS total_gross_amount,
    SUM(s.discount) AS total_discount,
    SUM(s.net_sales) AS total_net_sales
FROM sales s
GROUP BY s.order_date
ORDER BY s.order_date;

-- REPORT 3: Sales by store and region
SELECT
    st.region,
    st.store_id,
    st.store_name,
    st.city,
    COUNT(s.order_id) AS total_orders,
    COALESCE(SUM(s.quantity), 0) AS total_units_sold,
    COALESCE(SUM(s.net_sales), 0.00) AS total_net_sales
FROM stores st
LEFT JOIN sales s
    ON st.store_id = s.store_id
GROUP BY st.region, st.store_id, st.store_name, st.city
ORDER BY st.region, total_net_sales DESC, st.store_id;

-- REPORT 4: Sales by product category
SELECT
    p.category,
    COUNT(s.order_id) AS total_orders,
    COALESCE(SUM(s.quantity), 0) AS total_units_sold,
    COALESCE(SUM(s.gross_amount), 0.00) AS total_gross_amount,
    COALESCE(SUM(s.discount), 0.00) AS total_discount,
    COALESCE(SUM(s.net_sales), 0.00) AS total_net_sales
FROM products p
LEFT JOIN sales s
    ON p.product_id = s.product_id
GROUP BY p.category
ORDER BY total_net_sales DESC, p.category;

-- REPORT 5: Top five products by net sales
SELECT
    p.product_id,
    p.product_name,
    p.category,
    COUNT(s.order_id) AS total_orders,
    SUM(s.quantity) AS total_units_sold,
    SUM(s.net_sales) AS total_net_sales
FROM sales s
INNER JOIN products p
    ON s.product_id = p.product_id
GROUP BY p.product_id, p.product_name, p.category
ORDER BY total_net_sales DESC, p.product_id
LIMIT 5;

-- REPORT 6: Orders with missing customer, product or store references
SELECT
    'sales' AS source_table,
    s.order_id,
    s.customer_id,
    s.product_id,
    s.store_id,
    CONCAT_WS(
        '; ',
        CASE WHEN c.customer_id IS NULL THEN 'MISSING_CUSTOMER_REF' END,
        CASE WHEN p.product_id IS NULL THEN 'MISSING_PRODUCT_REF' END,
        CASE WHEN st.store_id IS NULL THEN 'MISSING_STORE_REF' END
    ) AS missing_reference_issue
FROM sales s
LEFT JOIN customers c
    ON s.customer_id = c.customer_id
LEFT JOIN products p
    ON s.product_id = p.product_id
LEFT JOIN stores st
    ON s.store_id = st.store_id
WHERE c.customer_id IS NULL
   OR p.product_id IS NULL
   OR st.store_id IS NULL

UNION ALL

SELECT
    'rejected_records' AS source_table,
    r.order_id,
    r.customer_id,
    r.product_id,
    r.store_id,
    CONCAT_WS(
        '; ',
        CASE WHEN c.customer_id IS NULL THEN 'MISSING_CUSTOMER_REF' END,
        CASE WHEN p.product_id IS NULL THEN 'MISSING_PRODUCT_REF' END,
        CASE WHEN st.store_id IS NULL THEN 'MISSING_STORE_REF' END
    ) AS missing_reference_issue
FROM rejected_records r
LEFT JOIN customers c
    ON r.customer_id = c.customer_id
LEFT JOIN products p
    ON r.product_id = p.product_id
LEFT JOIN stores st
    ON r.store_id = st.store_id
WHERE c.customer_id IS NULL
   OR p.product_id IS NULL
   OR st.store_id IS NULL
ORDER BY source_table, order_id;

-- REPORT 7: Duplicate order_id values
SELECT
    s.order_id,
    COUNT(*) AS occurrence_count
FROM sales s
GROUP BY s.order_id
HAVING COUNT(*) > 1
ORDER BY occurrence_count DESC, s.order_id;

-- REPORT 8: Rejected records grouped by rejection_reason
SELECT
    r.rejection_reason,
    COUNT(*) AS rejected_count
FROM rejected_records r
GROUP BY r.rejection_reason
ORDER BY rejected_count DESC, r.rejection_reason;

-- REPORT 9: Pipeline runs grouped by status
SELECT
    e.status,
    COUNT(*) AS run_count,
    MIN(e.start_time) AS first_run_time,
    MAX(e.start_time) AS last_run_time
FROM etl_run_log e
GROUP BY e.status
ORDER BY run_count DESC, e.status;

-- REPORT 10: Source, valid, rejected and loaded count comparison for each run_id
SELECT
    e.run_id,
    e.batch_name,
    e.status,
    e.start_time,
    e.end_time,
    ROUND(TIMESTAMPDIFF(MICROSECOND, e.start_time, e.end_time) / 1000000.0, 4) AS duration_seconds,
    e.source_count,
    e.valid_count,
    e.rejected_count,
    e.loaded_count,
    e.inserted_count,
    e.updated_count,
    (e.source_count - (e.valid_count + e.rejected_count)) AS source_balance_diff,
    (e.valid_count - e.loaded_count) AS load_diff,
    e.error_details
FROM etl_run_log e
ORDER BY e.start_time DESC;
