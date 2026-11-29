
from pathlib import Path

from ingestion.readers.csv_reader import read_csv_file
from ingestion.processors.pipeline import process_dataframe
from ingestion.validators.orders_validator import (
    validate_orders_dataset
)
from config.orders_config import ORDERS_SCHEMA


PROJECT_ROOT = Path(__file__).resolve().parents[1]

ORDERS_FILE = PROJECT_ROOT / "data" / "raw" / "orders.csv"


def test_orders_validator():

    print("\nOLIST ORDERS VALIDATION TEST")
    print("----------------------------")

    # Read original source data
    raw_df = read_csv_file(ORDERS_FILE)

    # Clean and convert data types
    converted_df, duplicate_df, processing_report = (
        process_dataframe(
            raw_df,
            schema=ORDERS_SCHEMA
        )
    )

    # Validate actual Olist records
    valid_df, rejected_df, summary = validate_orders_dataset(
        raw_df=raw_df,
        converted_df=converted_df
    )

    print("\nVALIDATION SUMMARY")
    print("------------------")
    print("Total records:", summary["total_records"])
    print("Valid records:", summary["valid_records"])
    print("Rejected records:", summary["rejected_records"])
    print("Exact duplicates:", len(duplicate_df))

    print("\nREJECTION DETAILS")

    if rejected_df.empty:
        print("No rejected records.")
    else:
        print(
            rejected_df["rejection_reason"]
            .value_counts()
            .to_string()
        )

        print("\nSample rejected records:")
        print(rejected_df.head(5).to_string(index=False))

    # Verify the expected dataset size
    assert summary["total_records"] == 99441
    assert summary["valid_records"] + summary["rejected_records"] == 99441

    print("\nOrders validation test passed!")


if __name__ == "__main__":
    test_orders_validator()
