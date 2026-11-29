
from pathlib import Path

from ingestion.ingestion_pipeline import run_ingestion_pipeline
from ingestion.validators.payments_validator import (
    validate_payments_dataset
)

from config.payments_config import PAYMENTS_SCHEMA


PROJECT_ROOT = Path(__file__).resolve().parents[1]

PAYMENTS_FILE = (
    PROJECT_ROOT / "data" / "raw" / "payments.csv"
)


def main():

    print("\nOLIST PAYMENTS INGESTION")
    print("========================")

    result = run_ingestion_pipeline(
        file_path=PAYMENTS_FILE,
        dataset_name="payments",
        schema=PAYMENTS_SCHEMA,
        range_rules=None,
        custom_validator=validate_payments_dataset
    )

    report = result["report"]

    print("\nFINAL SUMMARY")
    print("-------------")

    print("Input rows:", report["input_rows"])
    print("Duplicate rows:", report["duplicate_rows"])
    print(
        "Business validation rejected:",
        report["custom_rejected_rows"]
    )
    print("Numeric rejected:", report["numeric_rejected_rows"])
    print("Valid rows:", report["valid_rows"])
    print("Total rejected:", report["total_rejected_rows"])
    print("Status:", report["status"])

    print("\nProcessed file:", result["valid_file"])
    print("Execution report:", result["report_file"])


if __name__ == "__main__":
    main()
