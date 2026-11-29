CUSTOMERS_SCHEMA = {
    "customer_id": "string",
    "customer_unique_id": "string",
    "customer_zip_code_prefix": "string",
    "customer_city": "string",
    "customer_state": "string"
}

CUSTOMERS_REQUIRED_COLUMNS = [
    "customer_id",
    "customer_unique_id",
    "customer_zip_code_prefix",
    "customer_city",
    "customer_state"
]

CUSTOMERS_UNIQUE_COLUMNS = [
    "customer_id"
]