-- Problem 1: How many orders are there?
SELECT COUNT(*) AS total_orders
FROM raw.orders;

-- Problem 2: How many orders were delivered?
SELECT COUNT(*) AS delivered_orders
FROM raw.orders
WHERE order_status = 'delivered';

-- Problem 3: Top 10 cities by number of customer records
SELECT
    customer_city,
    COUNT(*) AS total_customers
FROM raw.customers
GROUP BY customer_city
ORDER BY total_customers DESC
LIMIT 10;

-- Problem 4: Total product-item revenue (excludes freight)
SELECT
    SUM(price::NUMERIC) AS total_revenue
FROM raw.order_items;

-- Problem 5: Top 10 products by revenue
SELECT
    product_id,
    SUM(price::NUMERIC) AS total_revenue
FROM raw.order_items
GROUP BY product_id
ORDER BY total_revenue DESC
LIMIT 10;