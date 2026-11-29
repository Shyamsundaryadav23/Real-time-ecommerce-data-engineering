
from pathlib import Path

from ingestion.ingestion_manager import ingest_file
from ingestion.processors.pipeline import process_dataframe

from ingestion.validators.products_validator import (
    validate_products_dataset
)

from config.products_config import PRODUCTS_SCHEMA


PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = PROJECT_ROOT / "data" / "raw"

PRODUCTS_FILE = RAW_DIR / "products.csv"
CATEGORY_FILE = RAW_DIR / "category_translation.csv"


def test_products_validator():

    raw_df = ingest_file(PRODUCTS_FILE)
    category_df = ingest_file(CATEGORY_FILE)

    converted_df, duplicate_df, processing_report = process_dataframe(
        raw_df,
        PRODUCTS_SCHEMA
    )

    valid_df, rejected_df, summary = validate_products_dataset(
        raw_df,
        converted_df,
        category_df
    )

    print("\nPRODUCTS VALIDATION TEST")
    print("========================")

    print("Input records:", len(raw_df))
    print("Exact duplicates:", len(duplicate_df))
    print("Valid records:", len(valid_df))
    print("Rejected records:", len(rejected_df))

    print("\nValidation summary:")

    for key, value in summary.items():
        print(f"{key}: {value}")

    print("\nCategory review status:")
    print(valid_df["category_review_status"].value_counts())

    assert len(valid_df) + len(rejected_df) == len(converted_df)

    assert (
        valid_df["category_review_status"].isin(
            ["PASS", "REVIEW"]
        ).all()
    )


if __name__ == "__main__":
    test_products_validator()
