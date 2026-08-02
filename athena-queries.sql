-- ============================================================
-- Athena Queries for S3 Tables (Iceberg) - ecommerce namespace
-- ============================================================
-- Prerequisites:
--   In Athena console, create a catalog connection to your S3 Tables bucket.
--   Go to Athena > Data sources > Create data source > S3 Tables
--   Select your S3 Tables bucket. This creates a catalog you can query.

-- 1. Basic: List all orders
SELECT * FROM ecommerce.orders LIMIT 10;

-- 2. Basic: List all products
SELECT * FROM ecommerce.products LIMIT 10;

-- 3. Revenue by category
SELECT
    category,
    COUNT(*) AS order_count,
    SUM(total_amount) AS total_revenue,
    ROUND(AVG(total_amount), 2) AS avg_order_value
FROM ecommerce.orders
WHERE status != 'cancelled'
GROUP BY category
ORDER BY total_revenue DESC;

-- 4. Top customers by spend
SELECT
    customer_name,
    COUNT(*) AS orders,
    SUM(total_amount) AS total_spent,
    ROUND(AVG(total_amount), 2) AS avg_order
FROM ecommerce.orders
WHERE status != 'cancelled'
GROUP BY customer_name
ORDER BY total_spent DESC
LIMIT 10;

-- 5. Orders by status breakdown
SELECT
    status,
    COUNT(*) AS order_count,
    SUM(total_amount) AS total_amount
FROM ecommerce.orders
GROUP BY status
ORDER BY order_count DESC;

-- 6. Revenue by state
SELECT
    shipping_state,
    COUNT(*) AS orders,
    SUM(total_amount) AS revenue
FROM ecommerce.orders
WHERE status = 'delivered'
GROUP BY shipping_state
ORDER BY revenue DESC;

-- 7. Product catalog by price tier
SELECT
    price_tier,
    COUNT(*) AS product_count,
    ROUND(AVG(base_price), 2) AS avg_price,
    ROUND(AVG(rating), 2) AS avg_rating
FROM ecommerce.products
GROUP BY price_tier
ORDER BY avg_price;

-- 8. Out-of-stock products
SELECT product_id, name, category, base_price, rating
FROM ecommerce.products
WHERE in_stock = false;

-- 9. Cross-table: Join orders with products for enriched view
SELECT
    o.order_id,
    o.customer_name,
    o.product,
    p.brand,
    p.subcategory,
    p.price_tier,
    o.quantity,
    o.total_amount,
    o.status,
    o.order_date
FROM ecommerce.orders o
JOIN ecommerce.products p ON o.product = p.name
WHERE o.status != 'cancelled'
ORDER BY o.order_date DESC;

-- 10. Brand performance (cross-table)
SELECT
    p.brand,
    COUNT(*) AS orders,
    SUM(o.total_amount) AS revenue,
    ROUND(AVG(p.rating), 2) AS avg_product_rating
FROM ecommerce.orders o
JOIN ecommerce.products p ON o.product = p.name
WHERE o.status != 'cancelled'
GROUP BY p.brand
ORDER BY revenue DESC;

-- 11. Iceberg time travel - query table as of a specific snapshot
-- Note: Athena engine v3 uses FOR TIMESTAMP AS OF (FOR SYSTEM_TIME AS OF was v2 syntax)
-- SELECT * FROM ecommerce.orders FOR TIMESTAMP AS OF TIMESTAMP '2025-11-20 00:00:00';

-- 12. Iceberg metadata: check table snapshots
-- SELECT * FROM "ecommerce"."orders$snapshots";
