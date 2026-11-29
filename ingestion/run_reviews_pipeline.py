
from pathlib import Path

from ingestion.ingestion_pipeline import run_ingestion_pipeline
from ingestion.ingestion_manager import ingest_file

from ingestion.validators.reviews_validator import (
    validate_reviews_dataset
)

from config.reviews_config import REVIEWS_SCHEMA


PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = PROJECT_ROOT / "data" / "raw"

REVIEWS_FILE = RAW_DIR / "reviews.csv"
ORDERS_FILE = RAW_DIR / "orders.csv"


def main():

    print("\nOLIST REVIEWS INGESTION")
    print("=======================")

    orders_df = ingest_file(ORDERS_FILE)

    result = run_ingestion_pipeline(
        file_path=REVIEWS_FILE,
        dataset_name="reviews",
        schema=REVIEWS_SCHEMA,
        range_rules=None,
        custom_validator=validate_reviews_dataset,
        custom_validator_kwargs={
            "orders_df": orders_df
        }
    )

    report = result["report"]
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

    print("\nREVIEW QUALITY")
    print("--------------")
    print(
        "Repeated review ID records:",
        validation_summary["repeated_review_id_records"]
    )
    print(
        "Unmatched order records:",
        validation_summary["unmatched_order_records"]
    )
    print(
        "Invalid review scores:",
        validation_summary["invalid_review_scores"]
    )
    print(
        "Chronology warnings:",
        validation_summary["chronology_warning_records"]
    )

    print("\nStatus:", report["status"])
    print("\nProcessed file:", result["valid_file"])
    print("Execution report:", result["report_file"])


if __name__ == "__main__":
    main()
