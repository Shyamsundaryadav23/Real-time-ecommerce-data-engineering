
import pandas as pd

from ingestion.validators.data_validator import (
    validate_dataframe
)


def test_data_validator():

    data = {
        "order_id": [
            "ORD001",
            "ORD002",
            "ORD002",
            "ORD004"
        ],
        "customer_id": [
            "CUS001",
            "CUS002",
            None,
            "CUS004"
        ],
        "amount": [
            250.50,
            500.00,
            500.00,
            700.00
        ]
    }

    df = pd.DataFrame(data)

    report = validate_dataframe(
        df,
        required_columns=[
            "order_id",
            "customer_id",
            "amount"
        ],
        unique_columns=[
            "order_id"
        ]
    )

    print("\nDATA QUALITY VALIDATION TEST")
    print("-----------------------------")

    print("\nValidation report:")

    for result in report["results"]:
        print(result)

    print("\nOverall result:")
    print(report)

    assert report["overall_passed"] is False

    assert report["total_checks"] == 3

    assert report["failed_checks"] == 2

    print("\nData validation test passed!")


if __name__ == "__main__":
    test_data_validator()
