-- Problem 6: Revenue by product category
SELECT
    p.product_category_name,
    SUM(oi.price::NUMERIC) AS category_revenue
FROM raw.order_items AS oi
JOIN raw.products AS p
    ON oi.product_id = p.product_id
GROUP BY p.product_category_name
ORDER BY category_revenue DESC;