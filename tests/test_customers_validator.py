
from pathlib import Path

from ingestion.ingestion_manager import ingest_file
from ingestion.validators.customers_validator import (
    validate_customers_dataset
)
from config.customers_config import CUSTOMERS_SCHEMA
from ingestion.processors.pipeline import process_dataframe


PROJECT_ROOT = Path(__file__).resolve().parents[1]
CUSTOMERS_FILE = PROJECT_ROOT / "data" / "raw" / "customers.csv"


def test_customers_validator():

    raw_df = ingest_file(CUSTOMERS_FILE)

    converted_df, duplicate_df, report = process_dataframe(
        raw_df,
        CUSTOMERS_SCHEMA
    )

    valid_df, rejected_df, summary = validate_customers_dataset(
        raw_df,
        converted_df
    )

    print("\nCUSTOMERS VALIDATION TEST")
    print("=========================")

    print("Input records:", len(raw_df))
    print("Exact duplicates:", len(duplicate_df))
    print("Valid records:", len(valid_df))
    print("Rejected records:", len(rejected_df))

    print("\nValidation summary:")
    for key, value in summary.items():
        print(f"{key}: {value}")

    assert len(valid_df) + len(rejected_df) == len(converted_df)
    assert len(valid_df) == summary["valid_records"]
    assert len(rejected_df) == summary["rejected_records"]


if __name__ == "__main__":
    test_customers_validator()
