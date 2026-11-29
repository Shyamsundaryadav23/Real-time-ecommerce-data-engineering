
import json
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
PROCESSED_DIR = PROJECT_ROOT / "data" / "processed"

EXPECTED_ROWS = {
    "customers": 99441,
    "orders": 99441,
    "order_items": 112650,
    "payments": 103886,
    "products": 32951,
    "sellers": 3095,
    "reviews": 99224,
    "geolocation": 1000163,
    "category_translation": 71
}


def get_latest_report(dataset_name):

    reports = list(
        PROCESSED_DIR.glob(f"{dataset_name}_report_*.json")
    )

    if not reports:
        raise FileNotFoundError(
            f"No execution report found for {dataset_name}"
        )

    return max(reports, key=lambda path: path.stat().st_mtime)


def test_master_ingestion_outputs():

    print("\nMASTER INGESTION OUTPUT VERIFICATION")
    print("====================================")

    passed = 0

    for dataset, expected_rows in EXPECTED_ROWS.items():

        report_path = get_latest_report(dataset)

        with open(report_path, "r", encoding="utf-8") as file:
            report = json.load(file)

        assert report["input_rows"] == expected_rows, (
            f"{dataset}: unexpected input row count"
        )

        assert report["status"] in [
            "success",
            "completed_with_rejections"
        ], f"{dataset}: unexpected pipeline status"

        valid_file = Path(report["valid_file"])

        assert valid_file.exists(), (
            f"{dataset}: processed CSV is missing"
        )

        duplicate_rows = report["duplicate_rows"]
        valid_rows = report["valid_rows"]
        numeric_rejected = report["numeric_rejected_rows"]
        custom_rejected = report["custom_rejected_rows"]

        reconciled_rows = (
            duplicate_rows
            + valid_rows
            + numeric_rejected
            + custom_rejected
        )

        assert reconciled_rows == expected_rows, (
            f"{dataset}: row count reconciliation failed. "
            f"Expected {expected_rows}, got {reconciled_rows}"
        )

        print(
            f"PASS | {dataset:22} | "
            f"Input: {expected_rows:>9,} | "
            f"Valid: {valid_rows:>9,}"
        )

        passed += 1

    print("\nVERIFICATION SUMMARY")
    print("--------------------")
    print("Datasets checked:", len(EXPECTED_ROWS))
    print("Passed:", passed)
    print("Failed:", len(EXPECTED_ROWS) - passed)

    assert passed == len(EXPECTED_ROWS)


if __name__ == "__main__":
    test_master_ingestion_outputs()
