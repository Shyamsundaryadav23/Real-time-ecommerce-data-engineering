
from pathlib import Path

from ingestion.ingestion_manager import ingest_file
from ingestion.processors.pipeline import process_dataframe

from ingestion.validators.geolocation_validator import (
    validate_geolocation_dataset
)

from config.geolocation_config import GEOLOCATION_SCHEMA

PROJECT_ROOT = Path(__file__).resolve().parents[1]

GEOLOCATION_FILE = (
    PROJECT_ROOT / "data" / "raw" / "geolocation.csv"
)

def test_geolocation_validator():

    raw_df = ingest_file(GEOLOCATION_FILE)

    converted_df, duplicate_df, processing_report = process_dataframe(
        raw_df,
        GEOLOCATION_SCHEMA
    )

    valid_df, rejected_df, summary = validate_geolocation_dataset(
        raw_df,
        converted_df
    )

    print("\nGEOLOCATION VALIDATION TEST")
    print("===========================")

    print("Input records:", len(raw_df))
    print("Exact duplicates:", len(duplicate_df))
    print("Valid records:", len(valid_df))
    print("Rejected records:", len(rejected_df))

    print("\nValidation summary:")

    for key, value in summary.items():
        print(f"{key}: {value}")

    assert len(valid_df) + len(rejected_df) == len(converted_df)

if __name__ == "__main__":
    test_geolocation_validator()