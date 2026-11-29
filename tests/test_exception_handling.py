
from ingestion.ingestion_manager import ingest_file

from ingestion.utils.exceptions import (
    FileValidationError
)


def test_exception_handling():

    print("\nEXCEPTION HANDLING TEST")
    print("-----------------------")

    # Test 1: Valid file
    try:

        df = ingest_file(
            "data/raw/sample_orders.json"
        )

        print(
            f"Valid file processed: {len(df)} rows"
        )

    except Exception as error:

        print(f"Unexpected error: {error}")
        raise

    # Test 2: Missing file
    try:

        ingest_file(
            "data/raw/missing_file.csv"
        )

        assert False, "Expected FileValidationError"

    except FileValidationError as error:

        print(f"Missing file handled: {error}")

    # Test 3: Unsupported extension
    try:

        ingest_file(
            "data/raw/sample.txt"
        )

        assert False, "Expected FileValidationError"

    except FileValidationError as error:

        print(f"Unsupported file handled: {error}")

    print("\nException handling test passed!")


if __name__ == "__main__":
    test_exception_handling()
