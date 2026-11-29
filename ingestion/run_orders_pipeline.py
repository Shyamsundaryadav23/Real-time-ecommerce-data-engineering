
from pathlib import Path

from ingestion.ingestion_pipeline import run_ingestion_pipeline
from ingestion.validators.orders_validator import (
    validate_orders_dataset
)

from config.orders_config import ORDERS_SCHEMA


PROJECT_ROOT = Path(__file__).resolve().parents[1]

ORDERS_FILE = (
    PROJECT_ROOT
    / "data"
    / "raw"
    / "orders.csv"
)


def main():

    print("\nOLIST ORDERS INGESTION")
    print("======================")

    result = run_ingestion_pipeline(
        file_path=ORDERS_FILE,
        dataset_name="orders",
        schema=ORDERS_SCHEMA,
        range_rules=None,
        custom_validator=validate_orders_dataset
    )

    report = result["report"]

    print("\nFINAL SUMMARY")
    print("-------------")
    print("Input rows:", report["input_rows"])
    print("Duplicate rows:", report["duplicate_rows"])
    print("Valid rows:", report["valid_rows"])
    print("Rejected rows:", report["total_rejected_rows"])
    print(
    "Business validation rejected:",
    report["custom_rejected_rows"]
    )
    print("Status:", report["status"])

    print("\nProcessed file:", result["valid_file"])
    print("Execution report:", result["report_file"])


if __name__ == "__main__":
    main()
