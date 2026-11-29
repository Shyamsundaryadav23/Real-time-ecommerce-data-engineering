
from pathlib import Path

from ingestion.ingestion_pipeline import run_ingestion_pipeline
from ingestion.validators.customers_validator import (
    validate_customers_dataset
)
from config.customers_config import CUSTOMERS_SCHEMA


PROJECT_ROOT = Path(__file__).resolve().parents[1]

CUSTOMERS_FILE = (
    PROJECT_ROOT / "data" / "raw" / "customers.csv"
)


def main():

    print("\nOLIST CUSTOMERS INGESTION")
    print("=========================")

    result = run_ingestion_pipeline(
        file_path=CUSTOMERS_FILE,
        dataset_name="customers",
        schema=CUSTOMERS_SCHEMA,
        range_rules=None,
        custom_validator=validate_customers_dataset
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
    print("Valid rows:", report["valid_rows"])
    print("Total rejected:", report["total_rejected_rows"])
    print("Status:", report["status"])

    print("\nProcessed file:", result["valid_file"])
    print("Execution report:", result["report_file"])


if __name__ == "__main__":
    main()
