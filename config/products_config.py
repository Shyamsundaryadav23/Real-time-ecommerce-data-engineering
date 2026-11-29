PRODUCTS_SCHEMA = {
    "product_id": "string",
    "product_category_name": "string",
    "product_name_lenght": "integer",
    "product_description_lenght": "integer",
    "product_photos_qty": "integer",
    "product_weight_g": "float",
    "product_length_cm": "float",
    "product_height_cm": "float",
    "product_width_cm": "float"
}

PRODUCTS_REQUIRED_COLUMNS = [
    "product_id"
]

PRODUCTS_UNIQUE_COLUMNS = [
    "product_id"
]

PRODUCTS_RANGE_RULES = {
    "product_name_lenght": {"min": 0},
    "product_description_lenght": {"min": 0},
    "product_photos_qty": {"min": 0},
    "product_weight_g": {"min": 0},
    "product_length_cm": {"min": 0},
    "product_height_cm": {"min": 0},
    "product_width_cm": {"min": 0}
}