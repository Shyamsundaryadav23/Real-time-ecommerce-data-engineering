
import tempfile
from pathlib import Path

import pandas as pd

from ingestion.ingestion_pipeline import run_ingestion_pipeline


def test_complete_ingestion_pipeline():

    print("\nCOMPLETE INGESTION PIPELINE TEST")
    print("--------------------------------")

    with tempfile.TemporaryDirectory() as temp_dir:

        temp_path = Path(temp_dir)

        # Create a sample source CSV
        source_df = pd.DataFrame({
            "order_id": [
                "ORD001",
                "ORD002",
                "ORD003",
                "ORD004",
                "ORD001"
            ],
            "amount": [
                "500",
                "-100",
                "250",
                "bad",
                "500"
            ],
            "review_score": [
                "5",
                "3",
                "6",
                "4",
                "5"
            ]
        })

        source_file = temp_path / "orders.csv"
        source_df.to_csv(source_file, index=False)

        # Define type conversion schema
        schema = {
            "order_id": "string",
            "amount": "float",
            "review_score": "integer"
        }

        # Define numeric validation rules
        range_rules = {
            "amount": {"min": 0},
            "review_score": {"min": 1, "max": 5}
        }

        result = run_ingestion_pipeline(
            file_path=source_file,
            dataset_name="orders",
            schema=schema,
            range_rules=range_rules,
            processed_dir=temp_path / "processed",
            rejected_dir=temp_path / "rejected"
        )

        # Verify results
        report = result["report"]

        assert report["input_rows"] == 5
        assert report["duplicate_rows"] == 1
        assert report["numeric_rejected_rows"] == 3
        assert report["valid_rows"] == 1
        assert report["total_rejected_rows"] == 4

        assert result["valid_df"].iloc[0]["order_id"] == "ORD001"

        assert result["valid_file"].exists()
        assert result["report_file"].exists()

        # Verify saved valid records
        saved_valid_df = pd.read_csv(result["valid_file"])
        assert len(saved_valid_df) == 1

        # Verify saved report
        assert report["status"] == "completed_with_rejections"

        print("\nPIPELINE SUMMARY")
        print("----------------")
        print("Input rows:", report["input_rows"])
        print("Duplicate rows:", report["duplicate_rows"])
        print("Numeric rejected:", report["numeric_rejected_rows"])
        print("Valid rows:", report["valid_rows"])
        print("Total rejected:", report["total_rejected_rows"])

        print("\nValid output:", result["valid_file"].name)
        print("Report output:", result["report_file"].name)

    print("\nComplete ingestion pipeline test passed!")


if __name__ == "__main__":
    test_complete_ingestion_pipeline()
