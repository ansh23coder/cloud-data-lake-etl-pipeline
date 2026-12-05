-- Select the database created by your Glue crawler first.
-- Example: USE sales_analytics;

-- 1. Validate the curated table
SELECT *
FROM orders
LIMIT 20;

-- 2. Revenue by region
SELECT
    region,
    ROUND(SUM(total_amount), 2) AS total_revenue,
    COUNT(DISTINCT order_id) AS total_orders
FROM orders
GROUP BY region
ORDER BY total_revenue DESC;

-- 3. Monthly revenue trend
SELECT
    order_year,
    order_month,
    ROUND(SUM(total_amount), 2) AS monthly_revenue,
    COUNT(*) AS order_count
FROM orders
GROUP BY order_year, order_month
ORDER BY order_year, order_month;

-- 4. Product performance
SELECT
    product,
    SUM(quantity) AS units_sold,
    ROUND(SUM(total_amount), 2) AS revenue
FROM orders
GROUP BY product
ORDER BY revenue DESC
LIMIT 10;

-- 5. Order status distribution
SELECT
    status,
    COUNT(*) AS order_count
FROM orders
GROUP BY status
ORDER BY order_count DESC;

-- 6. Partition filter example (replace with a partition available in your data)
SELECT region, ROUND(SUM(total_amount), 2) AS revenue
FROM orders
WHERE order_year = 2025 AND order_month = 1
GROUP BY region;
