
import pandas as pd

from ingestion.validators.data_validator import (
    validate_foreign_key
)


def test_foreign_key_validation():

    customers = pd.DataFrame({
        "customer_id": [
            "C001",
            "C002",
            "C003"
        ]
    })

    orders = pd.DataFrame({
        "order_id": [
            "ORD001",
            "ORD002",
            "ORD003",
            "ORD004"
        ],
        "customer_id": [
            "C001",
            "C002",
            "C999",
            "C999"
        ]
    })

    report = validate_foreign_key(
        child_df=orders,
        parent_df=customers,
        child_column="customer_id",
        parent_column="customer_id"
    )

    print("\nFOREIGN KEY VALIDATION TEST")
    print("---------------------------")

    print("\nValidation result:")

    print({
        key: value
        for key, value in report.items()
        if key != "unmatched_records"
    })

    print("\nUnmatched records:")
    print(report["unmatched_records"])

    assert report["passed"] is False

    assert report["unmatched_distinct_values"] == 1

    assert report["unmatched_rows"] == 2

    assert len(report["unmatched_records"]) == 2

    print("\nForeign key validation test passed!")


if __name__ == "__main__":
    test_foreign_key_validation()
