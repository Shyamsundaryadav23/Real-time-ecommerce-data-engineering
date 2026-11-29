
from pathlib import Path

from ingestion.ingestion_pipeline import run_ingestion_pipeline
from ingestion.ingestion_manager import ingest_file

from ingestion.validators.products_validator import (
    validate_products_dataset
)

from config.products_config import PRODUCTS_SCHEMA


PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = PROJECT_ROOT / "data" / "raw"

PRODUCTS_FILE = RAW_DIR / "products.csv"
CATEGORY_FILE = RAW_DIR / "category_translation.csv"


def main():

    print("\nOLIST PRODUCTS INGESTION")
    print("========================")

    category_df = ingest_file(CATEGORY_FILE)

    result = run_ingestion_pipeline(
        file_path=PRODUCTS_FILE,
        dataset_name="products",
        schema=PRODUCTS_SCHEMA,
        range_rules=None,
        custom_validator=validate_products_dataset,
        custom_validator_kwargs={
            "category_df": category_df
        }
    )

    report = result["report"]

    # Get category review counts from validator summary
    validation_summary = report["custom_validation_summary"]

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

    print("\nCATEGORY QUALITY")
    print("----------------")
    print(
        "Missing categories:",
        validation_summary["missing_categories"]
    )
    print(
        "Unmatched categories:",
        validation_summary["unmatched_categories"]
    )
    print(
        "Category review records:",
        validation_summary["category_review_records"]
    )

    print("\nStatus:", report["status"])
    print("\nProcessed file:", result["valid_file"])
    print("Execution report:", result["report_file"])


if __name__ == "__main__":
    main()
