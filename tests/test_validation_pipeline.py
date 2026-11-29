
import pandas as pd

from ingestion.validators.validation_pipeline import (
    run_quality_checks
)


def test_validation_pipeline():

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
            "C002"
        ],
        "amount": [
            250.50,
            500.00,
            -10.00,
            700.00
        ],
        "purchase_date": [
            "2018-01-10",
            "2018-01-11",
            "2018-01-12",
            "2018-01-13"
        ],
        "delivery_date": [
            "2018-01-15",
            "2018-01-10",
            "2018-01-18",
            "2018-01-20"
        ]
    })

    report = run_quality_checks(
        df=orders,

        required_columns=[
            "order_id",
            "customer_id",
            "amount"
        ],

        unique_columns=[
            "order_id"
        ],

        range_rules={
            "amount": {
                "min": 0
            }
        },

        foreign_key_rules=[
            {
                "parent_df": customers,
                "child_column": "customer_id",
                "parent_column": "customer_id"
            }
        ],

        timestamp_rules=[
            {
                "earlier_column": "purchase_date",
                "later_column": "delivery_date"
            }
        ]
    )

    print("\nCOMPLETE VALIDATION PIPELINE")
    print("----------------------------")

    for result in report["results"]:

        print(
            result["check"],
            "->",
            "PASSED" if result["passed"] else "FAILED"
        )

    print("\nFinal report:")
    print({
        key: value
        for key, value in report.items()
        if key != "results"
    })

    assert report["total_checks"] == 6
    assert report["passed_checks"] == 3
    assert report["failed_checks"] == 3
    assert report["overall_passed"] is False

    print("\nComplete validation pipeline test passed!")


if __name__ == "__main__":
    test_validation_pipeline()
