
from pathlib import Path

from ingestion.ingestion_manager import ingest_file
from ingestion.processors.pipeline import process_dataframe
from ingestion.validators.sellers_validator import (
    validate_sellers_dataset
)
from config.sellers_config import SELLERS_SCHEMA


PROJECT_ROOT = Path(__file__).resolve().parents[1]
SELLERS_FILE = PROJECT_ROOT / "data" / "raw" / "sellers.csv"


def test_sellers_validator():

    raw_df = ingest_file(SELLERS_FILE)

    converted_df, duplicate_df, processing_report = process_dataframe(
        raw_df,
        SELLERS_SCHEMA
    )

    valid_df, rejected_df, summary = validate_sellers_dataset(
        raw_df,
        converted_df
    )

    print("\nSELLERS VALIDATION TEST")
    print("=======================")

    print("Input records:", len(raw_df))
    print("Exact duplicates:", len(duplicate_df))
    print("Valid records:", len(valid_df))
    print("Rejected records:", len(rejected_df))

    print("\nValidation summary:")
    for key, value in summary.items():
        print(f"{key}: {value}")

    assert len(valid_df) + len(rejected_df) == len(converted_df)


if __name__ == "__main__":
    test_sellers_validator()
