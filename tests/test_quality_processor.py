
import tempfile
import pandas as pd

from ingestion.processors.quality_processor import (
    process_numeric_quality
)


def test_quality_processor():

    print("\nQUALITY PROCESSOR TEST")
    print("----------------------")

    orders_df = pd.DataFrame({
        "order_id": ["ORD001", "ORD002", "ORD003", "ORD004"],
        "amount": ["500", "-100", "250", "bad"],
        "review_score": ["5", "3", "6", "4"]
    })

    range_rules = {
        "amount": {"min": 0},
        "review_score": {"min": 1, "max": 5}
    }

    with tempfile.TemporaryDirectory() as temp_dir:

        valid_df, rejected_df, rejection_file = (
            process_numeric_quality(
                df=orders_df,
                dataset_name="orders",
                range_rules=range_rules,
                source_file="orders.csv",
                output_dir=temp_dir
            )
        )

        print("\nVALID RECORDS:")
        print(valid_df)

        print("\nREJECTED RECORDS:")
        print(rejected_df)

        print("\nRESULT SUMMARY")
        print("Total records:", len(orders_df))
        print("Valid records:", len(valid_df))
        print("Rejected records:", len(rejected_df))

        assert len(valid_df) == 1
        assert len(rejected_df) == 3
        assert valid_df.iloc[0]["order_id"] == "ORD001"

        assert rejection_file is not None
        assert rejection_file.exists()

        saved_df = pd.read_csv(rejection_file)

        assert len(saved_df) == 3
        assert "rejection_reason" in saved_df.columns

        assert "amount: below minimum 0" in (
            saved_df.loc[
                saved_df["order_id"] == "ORD002",
                "rejection_reason"
            ].iloc[0]
        )

        assert "review_score: above maximum 5" in (
            saved_df.loc[
                saved_df["order_id"] == "ORD003",
                "rejection_reason"
            ].iloc[0]
        )

        print("\nRejected records saved successfully.")
        print("Rejection file:", rejection_file.name)

    print("\nQuality processor test passed!")


if __name__ == "__main__":
    test_quality_processor()
