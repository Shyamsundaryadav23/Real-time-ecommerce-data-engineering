
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
    DecimalType,
    TimestampType,
    DateType,
    BooleanType,
)


# ============================================================
# DIMENSION TABLES
# ============================================================

DIM_CUSTOMERS_SCHEMA = StructType([
    StructField("customer_id", StringType(), False),
    StructField("customer_unique_id", StringType(), True),
    StructField("customer_zip_code_prefix", StringType(), True),
    StructField("customer_city", StringType(), True),
    StructField("customer_state", StringType(), True),
])

DIM_PRODUCTS_SCHEMA = StructType([
    StructField("product_id", StringType(), False),
    StructField("product_category_name", StringType(), True),
    StructField("product_category_name_english", StringType(), True),
    StructField("product_name_lenght", IntegerType(), True),
    StructField("product_description_lenght", IntegerType(), True),
    StructField("product_photos_qty", IntegerType(), True),
    StructField("product_weight_g", DoubleType(), True),
    StructField("product_length_cm", DoubleType(), True),
    StructField("product_height_cm", DoubleType(), True),
    StructField("product_width_cm", DoubleType(), True),
    StructField("category_review_status", StringType(), True),
    StructField("category_translation_status", StringType(), True),
])

DIM_SELLERS_SCHEMA = StructType([
    StructField("seller_id", StringType(), False),
    StructField("seller_zip_code_prefix", StringType(), True),
    StructField("seller_city", StringType(), True),
    StructField("seller_state", StringType(), True),
])

DIM_DATE_SCHEMA = StructType([
    StructField("date_key", IntegerType(), False),
    StructField("full_date", DateType(), False),
    StructField("year", IntegerType(), True),
    StructField("quarter", IntegerType(), True),
    StructField("month", IntegerType(), True),
    StructField("month_name", StringType(), True),
    StructField("day", IntegerType(), True),
    StructField("day_of_week", IntegerType(), True),
    StructField("day_name", StringType(), True),
    StructField("is_weekend", BooleanType(), True),
])


# ============================================================
# FACT TABLES
# ============================================================

FACT_ORDERS_SCHEMA = StructType([
    StructField("order_id", StringType(), False),
    StructField("customer_id", StringType(), True),
    StructField("order_date_key", IntegerType(), True),
    StructField("order_status", StringType(), True),
    StructField("order_purchase_timestamp", TimestampType(), True),
    StructField("order_approved_at", TimestampType(), True),
    StructField("order_delivered_carrier_date", TimestampType(), True),
    StructField("order_delivered_customer_date", TimestampType(), True),
    StructField("order_estimated_delivery_date", DateType(), True),
    StructField("delivery_days", IntegerType(), True),
    StructField("estimated_delivery_days", IntegerType(), True),
    StructField("is_delivered_late", BooleanType(), True),
])

FACT_ORDER_ITEMS_SCHEMA = StructType([
    StructField("order_id", StringType(), False),
    StructField("order_item_id", IntegerType(), False),
    StructField("product_id", StringType(), True),
    StructField("seller_id", StringType(), True),
    StructField("shipping_limit_date", TimestampType(), True),
    StructField("price", DecimalType(14, 2), True),
    StructField("freight_value", DecimalType(14, 2), True),
    StructField("total_item_amount", DecimalType(14, 2), True),
])

FACT_PAYMENTS_SCHEMA = StructType([
    StructField("order_id", StringType(), False),
    StructField("payment_sequential", IntegerType(), False),
    StructField("payment_type", StringType(), True),
    StructField("payment_installments", IntegerType(), True),
    StructField("payment_value", DecimalType(14, 2), True),
])


# ============================================================
# CENTRAL SCHEMA REGISTRY
# ============================================================

GOLD_SCHEMAS = {
    "dim_customers": DIM_CUSTOMERS_SCHEMA,
    "dim_products": DIM_PRODUCTS_SCHEMA,
    "dim_sellers": DIM_SELLERS_SCHEMA,
    "dim_date": DIM_DATE_SCHEMA,
    "fact_orders": FACT_ORDERS_SCHEMA,
    "fact_order_items": FACT_ORDER_ITEMS_SCHEMA,
    "fact_payments": FACT_PAYMENTS_SCHEMA,
}
