
from pathlib import Path

from ingestion.ingestion_pipeline import run_ingestion_pipeline

from ingestion.validators.category_translation_validator import (
    validate_category_translation_dataset
)

from config.category_translation_config import (
    CATEGORY_TRANSLATION_SCHEMA
)


PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = PROJECT_ROOT / "data" / "raw"

CATEGORY_FILE = RAW_DIR / "category_translation.csv"


def main():

    print("\nOLIST CATEGORY TRANSLATION INGESTION")
    print("====================================")

    result = run_ingestion_pipeline(
        file_path=CATEGORY_FILE,
        dataset_name="category_translation",
        schema=CATEGORY_TRANSLATION_SCHEMA,
        range_rules=None,
        custom_validator=validate_category_translation_dataset
    )

    report = result["report"]
    summary = report["custom_validation_summary"]

    print("\nFINAL SUMMARY")
    print("-------------")

    print("Input rows:", report["input_rows"])
    print("Exact duplicate rows:", report["duplicate_rows"])
    print("Business validation rejected:", report["custom_rejected_rows"])
    print("Valid rows:", report["valid_rows"])
    print("Total rejected:", report["total_rejected_rows"])

    print("\nCATEGORY TRANSLATION QUALITY")
    print("----------------------------")

    for key, value in summary.items():
        print(f"{key}: {value}")

    print("\nStatus:", report["status"])
    print("\nProcessed file:", result["valid_file"])
    print("Execution report:", result["report_file"])


if __name__ == "__main__":
    main()
