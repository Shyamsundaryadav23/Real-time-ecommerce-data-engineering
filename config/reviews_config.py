
REVIEWS_SCHEMA = {
    "review_id": "string",
    "order_id": "string",
    "review_score": "integer",
    "review_comment_title": "string",
    "review_comment_message": "string",
    "review_creation_date": "datetime",
    "review_answer_timestamp": "datetime"
}

REVIEWS_REQUIRED_COLUMNS = [
    "review_id",
    "order_id",
    "review_score",
    "review_creation_date"
]

VALID_REVIEW_SCORES = [1, 2, 3, 4, 5]
