-- Problem 6: Revenue by product category
SELECT
    p.product_category_name,
    SUM(oi.price::NUMERIC) AS category_revenue
FROM raw.order_items AS oi
JOIN raw.products AS p
    ON oi.product_id = p.product_id
GROUP BY p.product_category_name
ORDER BY category_revenue DESC;


-- Which sellers generate the highest sales value on the platform?
SELECT
    s.seller_id,
    s.seller_city,
    s.seller_state,

    COUNT(*) AS items_sold,

    COUNT(DISTINCT oi.order_id) AS total_orders,

    ROUND(
        SUM(oi.price::numeric),
        2
    ) AS total_revenue

FROM raw.order_items oi

INNER JOIN raw.orders o
    ON oi.order_id = o.order_id

INNER JOIN raw.sellers s
    ON oi.seller_id = s.seller_id

WHERE o.order_status = 'delivered'

GROUP BY
    s.seller_id,
    s.seller_city,
    s.seller_state

ORDER BY total_revenue DESC

LIMIT 10;

-- Which product categories contribute the most revenue to the e-commerce platform?
SELECT
    COALESCE(
        ct.product_category_name_english,
        p.product_category_name,
        'Unknown'
    ) AS category_name,

    COUNT(*) AS total_items_sold,

    COUNT(DISTINCT oi.order_id) AS total_orders,

    ROUND(
        SUM(oi.price::numeric),
        2
    ) AS total_revenue

FROM raw.order_items oi

INNER JOIN raw.orders o
    ON oi.order_id = o.order_id

INNER JOIN raw.products p
    ON oi.product_id = p.product_id

LEFT JOIN raw.category_translation ct
    ON p.product_category_name = ct.product_category_name

WHERE o.order_status = 'delivered'

GROUP BY
    COALESCE(
        ct.product_category_name_english,
        p.product_category_name,
        'Unknown'
    )

ORDER BY total_revenue DESC

LIMIT 10;

--Which payment methods are most commonly used by customers, and how much payment value does each method contribute?
SELECT
    p.payment_type,

    COUNT(*) AS total_payment_records,

    COUNT(DISTINCT p.order_id) AS total_orders,

    ROUND(
        SUM(p.payment_value::numeric),
        2
    ) AS total_payment_value,

    ROUND(
        AVG(p.payment_value::numeric),
        2
    ) AS average_payment_value,

    ROUND(
        AVG(p.payment_installments::numeric),
        2
    ) AS average_installments

FROM raw.payments p

INNER JOIN raw.orders o
    ON p.order_id = o.order_id

WHERE o.order_status = 'delivered'

GROUP BY p.payment_type

ORDER BY total_payment_value DESC;

--How many customers purchased only once, and how many returned to make multiple purchases?

WITH customer_order_counts AS (
    SELECT
        c.customer_unique_id,
        COUNT(DISTINCT o.order_id) AS total_orders
    FROM raw.orders o
    INNER JOIN raw.customers c
        ON o.customer_id = c.customer_id
    WHERE o.order_status = 'delivered'
    GROUP BY c.customer_unique_id
)

SELECT
    CASE
        WHEN total_orders = 1 THEN 'One-time Customer'
        ELSE 'Repeat Customer'
    END AS customer_type,

    COUNT(*) AS total_customers,

    SUM(total_orders) AS total_orders,

    ROUND(AVG(total_orders), 2) AS average_orders_per_customer

FROM customer_order_counts

GROUP BY
    CASE
        WHEN total_orders = 1 THEN 'One-time Customer'
        ELSE 'Repeat Customer'
    END

ORDER BY total_customers DESC;

-- How many delivered orders arrived later than the estimated delivery date?

SELECT
    CASE
        WHEN order_delivered_customer_date::timestamp
             > order_estimated_delivery_date::timestamp
        THEN 'Late Delivery'
        ELSE 'On-Time or Early Delivery'
    END AS delivery_status,

    COUNT(*) AS total_orders,

    ROUND(
        100.0 * COUNT(*) /
        SUM(COUNT(*)) OVER (),
        2
    ) AS percentage_of_orders,

    ROUND(
        AVG(
            EXTRACT(
                EPOCH FROM (
                    order_delivered_customer_date::timestamp
                    - order_estimated_delivery_date::timestamp
                )
            ) / 86400.0
        ) FILTER (
            WHERE order_delivered_customer_date::timestamp
                  > order_estimated_delivery_date::timestamp
        ),
        2
    ) AS average_late_days

FROM raw.orders

WHERE order_status = 'delivered'
  AND order_delivered_customer_date IS NOT NULL
  AND order_estimated_delivery_date IS NOT NULL

GROUP BY delivery_status
ORDER BY total_orders DESC;

-- Is the e-commerce business growing or declining month by month?
WITH monthly_revenue AS (
    SELECT
        DATE_TRUNC(
            'month',
            o.order_purchase_timestamp::timestamp
        ) AS order_month,

        ROUND(SUM(oi.price::numeric), 2) AS total_revenue

    FROM raw.orders o

    INNER JOIN raw.order_items oi
        ON o.order_id = oi.order_id

    WHERE o.order_status = 'delivered'

    GROUP BY DATE_TRUNC(
        'month',
        o.order_purchase_timestamp::timestamp
    )
),

calendar_months AS (
    SELECT
        GENERATE_SERIES(
            (SELECT MIN(order_month) FROM monthly_revenue),
            (SELECT MAX(order_month) FROM monthly_revenue),
            INTERVAL '1 month'
        ) AS order_month
),

complete_monthly_revenue AS (
    SELECT
        c.order_month,
        COALESCE(m.total_revenue, 0) AS total_revenue

    FROM calendar_months c

    LEFT JOIN monthly_revenue m
        ON c.order_month = m.order_month
),

revenue_with_previous_month AS (
    SELECT
        order_month,
        total_revenue,

        LAG(total_revenue) OVER (
            ORDER BY order_month
        ) AS previous_month_revenue

    FROM complete_monthly_revenue
)

SELECT
    TO_CHAR(order_month, 'YYYY-MM') AS order_month,

    total_revenue,

    previous_month_revenue,

    CASE
        WHEN previous_month_revenue IS NULL
          OR previous_month_revenue = 0
        THEN NULL

        ELSE ROUND(
            100.0 * (
                total_revenue - previous_month_revenue
            ) / previous_month_revenue,
            2
        )
    END AS revenue_growth_percentage

FROM revenue_with_previous_month

ORDER BY order_month;

-- Who are the top 10 customers contributing the highest total product sales value?

SELECT
    c.customer_unique_id,

    c.customer_city,
    c.customer_state,

    COUNT(DISTINCT o.order_id) AS total_orders,

    COUNT(oi.order_item_id) AS total_items_purchased,

    ROUND(
        SUM(oi.price::numeric),
        2
    ) AS total_spending

FROM raw.customers c

INNER JOIN raw.orders o
    ON c.customer_id = o.customer_id

INNER JOIN raw.order_items oi
    ON o.order_id = oi.order_id

WHERE o.order_status = 'delivered'

GROUP BY
    c.customer_unique_id,
    c.customer_city,
    c.customer_state

ORDER BY total_spending DESC

LIMIT 10;