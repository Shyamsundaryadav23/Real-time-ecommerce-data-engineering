-- 6.1 Find total orders
SELECT COUNT(*) AS total_orders
FROM raw.orders;

-- 6.2 Find distinct customers
SELECT COUNT(DISTINCT customer_id) AS distinct_customers
FROM raw.customers;

-- 6.3 Find missing customer IDs
SELECT COUNT(*) AS missing_customer_ids
FROM raw.orders
WHERE customer_id IS NULL
   OR TRIM(customer_id) = '';

-- 6.4 Find duplicate order IDs
SELECT
    order_id,
    COUNT(*) AS duplicate_count
FROM raw.orders
GROUP BY order_id
HAVING COUNT(*) > 1;

-- 6.5 Find order status distribution
SELECT
    order_status,
    COUNT(*) AS total_orders
FROM raw.orders
GROUP BY order_status
ORDER BY total_orders DESC;

-- 6.6 Check total payment value
SELECT
    SUM(payment_value::NUMERIC) AS total_payment_value
FROM raw.payments
WHERE NULLIF(TRIM(payment_value), '') IS NOT NULL;

-- 6.7 Find invalid payment values
SELECT *
FROM raw.payments
WHERE NULLIF(TRIM(payment_value), '') IS NULL
   OR payment_value !~ '^[0-9]+(\.[0-9]+)?$';

-- 6.8 Find orders whose customer records do not exist
SELECT o.order_id, o.customer_id
FROM raw.orders AS o
LEFT JOIN raw.customers AS c
    ON o.customer_id = c.customer_id
WHERE c.customer_id IS NULL;
