
ORDER_ITEMS_SCHEMA = {
    "order_id": "string",
    "order_item_id": "integer",
    "product_id": "string",
    "seller_id": "string",
    "shipping_limit_date": "datetime",
    "price": "float",
    "freight_value": "float"
}

ORDER_ITEMS_REQUIRED_COLUMNS = [
    "order_id",
    "order_item_id",
    "product_id",
    "seller_id",
    "shipping_limit_date",
    "price",
    "freight_value"
]

ORDER_ITEMS_RANGE_RULES = {
    "order_item_id": {
        "min": 1
    },
    "price": {
        "min": 0,
        "exclusive_min": True
    },
    "freight_value": {
        "min": 0
    }
}
