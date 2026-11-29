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


-- How many orders has the e-commerce platform received, how many were delivered or canceled, and what is the delivery success rate?

  WITH order_summary AS (
    SELECT
        COUNT(DISTINCT order_id) AS total_orders,

        COUNT(DISTINCT order_id)
            FILTER (WHERE order_status = 'delivered')
            AS delivered_orders,

        COUNT(DISTINCT order_id)
            FILTER (WHERE order_status = 'canceled')
            AS canceled_orders,

        COUNT(DISTINCT order_id)
            FILTER (WHERE order_status = 'shipped')
            AS shipped_orders,

        COUNT(DISTINCT order_id)
            FILTER (WHERE order_status = 'unavailable')
            AS unavailable_orders

    FROM raw.orders
)

SELECT
    total_orders,
    delivered_orders,
    canceled_orders,
    shipped_orders,
    unavailable_orders,

    ROUND(
        100.0 * delivered_orders /
        NULLIF(total_orders, 0),
        2
    ) AS delivery_success_rate

FROM order_summary;

-- How much sales revenue did the platform generate each month?
SELECT
    TO_CHAR(
        DATE_TRUNC(
            'month',
            o.order_purchase_timestamp::timestamp
        ),
        'YYYY-MM'
    ) AS order_month,

    COUNT(DISTINCT o.order_id) AS total_orders,

    COUNT(*) AS total_items,

    ROUND(
        SUM(oi.price::numeric),
        2
    ) AS monthly_revenue

FROM raw.orders o

INNER JOIN raw.order_items oi
    ON o.order_id = oi.order_id

WHERE o.order_status = 'delivered'

GROUP BY DATE_TRUNC(
    'month',
    o.order_purchase_timestamp::timestamp
)

ORDER BY order_month;