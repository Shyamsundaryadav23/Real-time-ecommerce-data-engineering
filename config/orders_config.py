
# Schema configuration for Olist orders dataset

ORDERS_SCHEMA = {
    "order_id": "string",
    "customer_id": "string",
    "order_status": "string",
    "order_purchase_timestamp": "datetime",
    "order_approved_at": "datetime",
    "order_delivered_carrier_date": "datetime",
    "order_delivered_customer_date": "datetime",
    "order_estimated_delivery_date": "datetime"
}


# Required columns
ORDERS_REQUIRED_COLUMNS = [
    "order_id",
    "customer_id",
    "order_status",
    "order_purchase_timestamp"
]


# Accepted order statuses
VALID_ORDER_STATUSES = [
    "delivered",
    "shipped",
    "canceled",
    "unavailable",
    "invoiced",
    "processing",
    "created",
    "approved"
]


# Timestamp chronology rules
ORDERS_TIMESTAMP_RULES = [
    {
        "earlier_column": "order_purchase_timestamp",
        "later_column": "order_approved_at"
    },
    {
        "earlier_column": "order_approved_at",
        "later_column": "order_delivered_carrier_date"
    },
    {
        "earlier_column": "order_delivered_carrier_date",
        "later_column": "order_delivered_customer_date"
    }
]
