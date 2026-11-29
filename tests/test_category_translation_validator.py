
from pathlib import Path

from ingestion.ingestion_manager import ingest_file
from ingestion.processors.pipeline import process_dataframe

from ingestion.validators.category_translation_validator import (
    validate_category_translation_dataset
)

from config.category_translation_config import (
    CATEGORY_TRANSLATION_SCHEMA
)


PROJECT_ROOT = Path(__file__).resolve().parents[1]

CATEGORY_FILE = (
    PROJECT_ROOT
    / "data"
    / "raw"
    / "category_translation.csv"
)


def test_category_translation_validator():

    raw_df = ingest_file(CATEGORY_FILE)

    converted_df, duplicate_df, processing_report = process_dataframe(
        raw_df,
        CATEGORY_TRANSLATION_SCHEMA
    )

    valid_df, rejected_df, summary = (
        validate_category_translation_dataset(
            raw_df,
            converted_df
        )
    )

    print("\nCATEGORY TRANSLATION VALIDATION TEST")
    print("====================================")

    print("Input records:", len(raw_df))
    print("Exact duplicates:", len(duplicate_df))
    print("Valid records:", len(valid_df))
    print("Rejected records:", len(rejected_df))

    print("\nVALIDATION SUMMARY")
    print("------------------")

    for key, value in summary.items():
        print(f"{key}: {value}")

    assert len(valid_df) + len(rejected_df) == len(converted_df)


if __name__ == "__main__":
    test_category_translation_validator()
