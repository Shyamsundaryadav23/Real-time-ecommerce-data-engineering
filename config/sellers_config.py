
SELLERS_SCHEMA = {
    "seller_id": "string",
    "seller_zip_code_prefix": "string",
    "seller_city": "string",
    "seller_state": "string"
}

SELLERS_REQUIRED_COLUMNS = [
    "seller_id",
    "seller_zip_code_prefix",
    "seller_city",
    "seller_state"
]

SELLERS_UNIQUE_COLUMNS = [
    "seller_id"
]
