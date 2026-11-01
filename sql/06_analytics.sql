-- Problem 7: Top 10 customers by product-item spending
SELECT
    o.customer_id,
    SUM(oi.price::NUMERIC) AS total_spending
FROM raw.orders AS o
JOIN raw.order_items AS oi
    ON o.order_id = oi.order_id
GROUP BY o.customer_id
ORDER BY total_spending DESC
LIMIT 10;

-- Problem 8: Monthly product-item revenue
SELECT
    DATE_TRUNC(
        'month',
        o.order_purchase_timestamp::TIMESTAMP
    ) AS order_month,
    SUM(oi.price::NUMERIC) AS monthly_revenue
FROM raw.orders AS o
JOIN raw.order_items AS oi
    ON o.order_id = oi.order_id
GROUP BY order_month
ORDER BY order_month;

-- Problem 9: Average review score
SELECT
    AVG(review_score::NUMERIC) AS average_review_score
FROM raw.reviews
WHERE NULLIF(TRIM(review_score), '') IS NOT NULL;

-- Problem 10: Average delivery time in days
SELECT
    AVG(
        EXTRACT(
            EPOCH FROM (
                order_delivered_customer_date::TIMESTAMP
                - order_purchase_timestamp::TIMESTAMP
            )
        ) / 86400
    ) AS average_delivery_days
FROM raw.orders
WHERE order_delivered_customer_date IS NOT NULL
  AND order_purchase_timestamp IS NOT NULL;