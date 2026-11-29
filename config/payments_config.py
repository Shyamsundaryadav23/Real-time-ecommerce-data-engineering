
PAYMENTS_SCHEMA = {
    "order_id": "string",
    "payment_sequential": "integer",
    "payment_type": "string",
    "payment_installments": "integer",
    "payment_value": "float"
}

PAYMENTS_REQUIRED_COLUMNS = [
    "order_id",
    "payment_sequential",
    "payment_type",
    "payment_installments",
    "payment_value"
]

VALID_PAYMENT_TYPES = [
    "credit_card",
    "debit_card",
    "voucher",
    "boleto",
    "not_defined"
]

PAYMENTS_RANGE_RULES = {
    "payment_sequential": {
        "min": 1
    },
    "payment_installments": {
        "min": 1
    },
    "payment_value": {
        "min": 0
    }
}
