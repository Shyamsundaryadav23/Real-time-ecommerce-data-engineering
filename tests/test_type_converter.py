
import pandas as pd

from ingestion.processors.type_converter import (
    convert_column_types
)


def test_type_conversion():

    data = {
        "order_id": ["ORD001", "ORD002", "ORD003"],
        "price": ["250.50", "450.00", "invalid"],
        "review_score": ["5", "4", "invalid"],
        "purchase_date": [
            "2018-01-10",
            "2018-02-15",
            "invalid"
        ]
    }

    df = pd.DataFrame(data)

    schema = {
        "order_id": "string",
        "price": "float",
        "review_score": "integer",
        "purchase_date": "datetime"
    }

    converted_df, report = convert_column_types(
        df,
        schema
    )

    print("\nTYPE CONVERSION TEST")
    print("--------------------")

    print("\nConverted data:")
    print(converted_df)

    print("\nData types:")
    print(converted_df.dtypes)

    print("\nConversion report:")
    print(report)

    assert str(converted_df["order_id"].dtype) == "string"
    assert str(converted_df["price"].dtype) == "Float64"
    assert str(converted_df["review_score"].dtype) == "Int64"

    assert pd.isna(converted_df.loc[2, "price"])
    assert pd.isna(converted_df.loc[2, "purchase_date"])

    assert report["price"]["failed_conversions"] == 1
    assert report["review_score"]["failed_conversions"] == 1

    print("\nType conversion test passed!")


if __name__ == "__main__":
    test_type_conversion()
