
import pandas as pd

from ingestion.validators.data_validator import (
    validate_numeric_ranges
)


def test_numeric_validation():

    data = {
        "review_score": [5, 4, 0, 6, 3],
        "payment_installments": [1, 3, 0, 5, 2],
        "price": [250.50, 500.00, -10.00, 700.00, 100.00]
    }

    df = pd.DataFrame(data)

    rules = {
        "review_score": {
            "min": 1,
            "max": 5
        },
        "payment_installments": {
            "min": 1
        },
        "price": {
            "min": 0
        }
    }

    report = validate_numeric_ranges(
        df,
        rules
    )

    print("\nNUMERIC RANGE VALIDATION TEST")
    print("-----------------------------")

    print("\nValidation report:")
    print(report)

    assert report["passed"] is False

    assert report["violations"]["review_score"]["invalid_count"] == 2

    assert report["violations"]["payment_installments"]["invalid_count"] == 1

    assert report["violations"]["price"]["invalid_count"] == 1

    print("\nNumeric validation test passed!")


if __name__ == "__main__":
    test_numeric_validation()
