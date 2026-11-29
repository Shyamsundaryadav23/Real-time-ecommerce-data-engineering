
import tempfile
from pathlib import Path

import pandas as pd

from ingestion.utils.rejection_handler import save_rejected_records


def test_rejection_handler():

    print("\nREJECTED RECORD STORAGE TEST")
    print("----------------------------")

    rejected_data = pd.DataFrame({
        "order_id": ["ORD002", "ORD003"],
        "customer_id": ["C002", "C003"],
        "amount": [-100, 500]
    })

    with tempfile.TemporaryDirectory() as temp_dir:

        output_file = save_rejected_records(
            df=rejected_data,
            dataset_name="orders",
            rejection_reason="Invalid amount",
            source_file="orders.csv",
            output_dir=temp_dir
        )

        assert output_file is not None
        assert output_file.exists()

        saved_df = pd.read_csv(output_file)

        assert len(saved_df) == 2
        assert "rejection_reason" in saved_df.columns
        assert "dataset_name" in saved_df.columns
        assert "source_file" in saved_df.columns
        assert "rejected_at" in saved_df.columns

        assert (saved_df["dataset_name"] == "orders").all()
        assert (saved_df["rejection_reason"] == "Invalid amount").all()

        print("Rejected records:", len(saved_df))
        print("Output file:", output_file.name)
        print("Metadata columns:", [
            "dataset_name",
            "rejection_reason",
            "source_file",
            "rejected_at"
        ])

    print("\nRejection handler test passed!")


if __name__ == "__main__":
    test_rejection_handler()
