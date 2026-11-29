
from pathlib import Path

from ingestion.ingestion_manager import ingest_file
from ingestion.processors.pipeline import process_dataframe
from ingestion.validators.payments_validator import validate_payments_dataset
from config.payments_config import PAYMENTS_SCHEMA


PROJECT_ROOT = Path(__file__).resolve().parents[1]

PAYMENTS_FILE = PROJECT_ROOT / "data" / "raw" / "payments.csv"


def main():

    print("\nOLIST PAYMENTS VALIDATION TEST")
    print("==============================")

    # Step 1: Read actual payments dataset
    raw_df = ingest_file(PAYMENTS_FILE)

    print("Raw records:", len(raw_df))
    print("Columns:", list(raw_df.columns))

    # Step 2: Clean and convert data types
    converted_df, duplicate_df, processing_report = (
        process_dataframe(
            raw_df,
            schema=PAYMENTS_SCHEMA
        )
    )

    # Step 3: Run payments-specific validation
    valid_df, rejected_df, summary = (
        validate_payments_dataset(
            raw_df=raw_df,
            converted_df=converted_df
        )
    )

    # Step 4: Display results
    print("\nVALIDATION SUMMARY")
    print("------------------")

    print("Total records:", summary["total_records"])
    print("Valid records:", summary["valid_records"])
    print("Rejected records:", summary["rejected_records"])
    print("Exact duplicate records:", len(duplicate_df))

    if not rejected_df.empty:

        print("\nREJECTION REASONS")
        print("-----------------")

        print(
            rejected_df["rejection_reason"]
            .value_counts()
            .to_string()
        )

        print("\nSAMPLE REJECTED RECORDS")
        print("----------------------")

        print(
            rejected_df[
                [
                    "order_id",
                    "payment_installments",
                    "payment_value",
                    "rejection_reason"
                ]
            ].head(10).to_string(index=False)
        )

    # Step 5: Verify record counts
    assert len(valid_df) + len(rejected_df) == len(converted_df)

    assert summary["total_records"] == len(converted_df)

    print("\nPayments validation test passed!")


if __name__ == "__main__":
    main()
