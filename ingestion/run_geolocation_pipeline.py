
from pathlib import Path

from ingestion.ingestion_pipeline import run_ingestion_pipeline

from ingestion.validators.geolocation_validator import (
    validate_geolocation_dataset
)

from config.geolocation_config import GEOLOCATION_SCHEMA


PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = PROJECT_ROOT / "data" / "raw"

GEOLOCATION_FILE = RAW_DIR / "geolocation.csv"


def main():

    print("\nOLIST GEOLOCATION INGESTION")
    print("===========================")

    result = run_ingestion_pipeline(
        file_path=GEOLOCATION_FILE,
        dataset_name="geolocation",
        schema=GEOLOCATION_SCHEMA,
        range_rules=None,
        custom_validator=validate_geolocation_dataset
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

    print("\nGEOLOCATION QUALITY")
    print("-------------------")

    for key, value in summary.items():
        print(f"{key}: {value}")

    print("\nStatus:", report["status"])
    print("\nProcessed file:", result["valid_file"])
    print("Execution report:", result["report_file"])


if __name__ == "__main__":
    main()
