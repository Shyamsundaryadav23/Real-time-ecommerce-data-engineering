
import pandas as pd

from ingestion.validators.data_validator import (
    validate_timestamp_order
)


def test_timestamp_validation():

    data = {
        "order_id": [
            "ORD001",
            "ORD002",
            "ORD003",
            "ORD004"
        ],

        "purchase_date": [
            "2018-01-10 10:00:00",
            "2018-01-11 11:00:00",
            "2018-01-12 12:00:00",
            "2018-01-13 13:00:00"
        ],

        "delivery_date": [
            "2018-01-15 10:00:00",
            "2018-01-10 09:00:00",
            None,
            "2018-01-18 14:00:00"
        ]
    }

    df = pd.DataFrame(data)

    report = validate_timestamp_order(
        df,
        earlier_column="purchase_date",
        later_column="delivery_date"
    )

    print("\nTIMESTAMP VALIDATION TEST")
    print("-------------------------")

    print("\nValidation report:")

    print({
        key: value
        for key, value in report.items()
        if key != "invalid_records"
    })

    print("\nInvalid records:")
    print(report["invalid_records"])

    assert report["passed"] is False

    assert report["invalid_rows"] == 1

    assert (
        report["invalid_records"].iloc[0]["order_id"]
        == "ORD002"
    )

    print("\nTimestamp validation test passed!")


if __name__ == "__main__":
    test_timestamp_validation()
