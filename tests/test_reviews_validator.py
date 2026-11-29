
from pathlib import Path

from ingestion.ingestion_manager import ingest_file
from ingestion.processors.pipeline import process_dataframe

from ingestion.validators.reviews_validator import (
    validate_reviews_dataset
)

from config.reviews_config import REVIEWS_SCHEMA


PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = PROJECT_ROOT / "data" / "raw"

REVIEWS_FILE = RAW_DIR / "reviews.csv"
ORDERS_FILE = RAW_DIR / "orders.csv"


def test_reviews_validator():

    raw_df = ingest_file(REVIEWS_FILE)
    orders_df = ingest_file(ORDERS_FILE)

    converted_df, duplicate_df, processing_report = process_dataframe(
        raw_df,
        REVIEWS_SCHEMA
    )

    valid_df, rejected_df, summary = validate_reviews_dataset(
        raw_df,
        converted_df,
        orders_df
    )

    print("\nREVIEWS VALIDATION TEST")
    print("=======================")

    print("Input records:", len(raw_df))
    print("Exact duplicates:", len(duplicate_df))
    print("Valid records:", len(valid_df))
    print("Rejected records:", len(rejected_df))

    print("\nValidation summary:")

    for key, value in summary.items():
        print(f"{key}: {value}")

    print("\nReview quality flags:")
    print(valid_df["review_quality_flag"].value_counts().head(10))

    assert len(valid_df) + len(rejected_df) == len(converted_df)


if __name__ == "__main__":
    test_reviews_validator()
