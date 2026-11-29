
import pandas as pd

from ingestion.processors.cleaner import clean_dataframe


def test_clean_dataframe():

    sample_data = {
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
            "250",
            "500",
            "500",
            ""
        ]
    }

    df = pd.DataFrame(sample_data)

    cleaned_df, duplicate_df, report = clean_dataframe(df)

    print("\nDATA CLEANING TEST")
    print("------------------")

    print("\nCleaned data:")
    print(cleaned_df)

    print("\nDuplicate records:")
    print(duplicate_df)

    print("\nCleaning report:")
    print(report)

    assert len(cleaned_df) == 3
    assert len(duplicate_df) == 1

    assert list(cleaned_df.columns) == [
        "order_id",
        "customer_name",
        "amount"
    ]

    assert cleaned_df.iloc[0]["order_id"] == "ORD001"
    assert pd.isna(cleaned_df.iloc[2]["amount"])

    assert report["original_rows"] == 4
    assert report["cleaned_rows"] == 3
    assert report["duplicate_rows"] == 1

    print("\nData cleaning test passed!")


if __name__ == "__main__":
    test_clean_dataframe()
