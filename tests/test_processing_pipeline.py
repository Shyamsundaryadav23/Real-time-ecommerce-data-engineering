
import pandas as pd

from ingestion.processors.pipeline import process_dataframe


def test_processing_pipeline():

    data = {
        " Order ID ": [
            " ORD001 ",
            " ORD002 ",
            " ORD002 ",
            " ORD003 "
        ],
        "Customer Name": [
            " Alice ",
            " Bob ",
            " Bob ",
            " Charlie "
        ],
        "Amount": [
            "250.50",
            "500.00",
            "500.00",
            "invalid"
        ]
    }

    df = pd.DataFrame(data)

    schema = {
        "order_id": "string",
        "customer_name": "string",
        "amount": "float"
    }

    processed_df, duplicate_df, report = (
        process_dataframe(df, schema)
    )

    print("\nPROCESSING PIPELINE TEST")
    print("------------------------")

    print("\nProcessed data:")
    print(processed_df)

    print("\nDuplicate data:")
    print(duplicate_df)

    print("\nProcessing report:")
    print(report)

    assert len(processed_df) == 3
    assert len(duplicate_df) == 1

    assert str(processed_df["amount"].dtype) == "Float64"

    assert pd.isna(processed_df.iloc[2]["amount"])

    assert report["cleaning"]["original_rows"] == 4
    assert report["cleaning"]["cleaned_rows"] == 3
    assert report["cleaning"]["duplicate_rows"] == 1

    assert (
        report["type_conversion"]["amount"]
        ["failed_conversions"] == 1
    )

    print("\nProcessing pipeline test passed!")


if __name__ == "__main__":
    test_processing_pipeline()
