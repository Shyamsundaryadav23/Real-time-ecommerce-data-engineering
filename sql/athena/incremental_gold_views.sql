-- Incremental Gold unified Athena views
-- Database: olist_ecommerce_warehouse

CREATE OR REPLACE VIEW fact_orders_incremental AS
SELECT * FROM batch_01_fact_orders
UNION ALL
SELECT * FROM batch_02_fact_orders
UNION ALL
SELECT * FROM batch_03_fact_orders
UNION ALL
SELECT * FROM batch_04_fact_orders;

CREATE OR REPLACE VIEW fact_order_items_incremental AS
SELECT * FROM batch_01_fact_order_items
UNION ALL
SELECT * FROM batch_02_fact_order_items
UNION ALL
SELECT * FROM batch_03_fact_order_items
UNION ALL
SELECT * FROM batch_04_fact_order_items;

CREATE OR REPLACE VIEW fact_payments_incremental AS
SELECT * FROM batch_01_fact_payments
UNION ALL
SELECT * FROM batch_02_fact_payments
UNION ALL
SELECT * FROM batch_03_fact_payments
UNION ALL
SELECT * FROM batch_04_fact_payments;

-- Execute each statement separately in Athena.
