
import tempfile
from pathlib import Path

from ingestion.ingestion_manager import ingest_file


def run_test(test_name, file_path, expected_exception):

    try:
        ingest_file(file_path)

    except expected_exception:
        print(f"PASS | {test_name}")
        return True

    except Exception as error:
        print(
            f"FAIL | {test_name} | "
            f"Unexpected: {type(error).__name__}: {error}"
        )
        return False

    print(f"FAIL | {test_name} | No exception raised")
    return False


def main():

    print("\nINGESTION ERROR HANDLING TESTS")
    print("==============================")

    results = []

    with tempfile.TemporaryDirectory() as temp_dir:

        temp = Path(temp_dir)

        missing_file = temp / "missing.csv"

        empty_csv = temp / "empty.csv"
        empty_csv.write_text("", encoding="utf-8")

        wrong_extension = temp / "sample.txt"
        wrong_extension.write_text(
            "id,name\n1,Shyam",
            encoding="utf-8"
        )

        malformed_csv = temp / "malformed.csv"
        malformed_csv.write_text(
            'id,name\n1,"Shyam',
            encoding="utf-8"
        )

        invalid_json = temp / "invalid.json"
        invalid_json.write_text(
            '{"id": 1, "name": }',
            encoding="utf-8"
        )

        empty_json = temp / "empty.json"
        empty_json.write_text("[]", encoding="utf-8")

        from ingestion.utils.exceptions import (
            IngestionError,
            FileValidationError,
            DataProcessingError
        )

        cases = [
            (
                "Missing file",
                missing_file,
                (FileNotFoundError, IngestionError)
            ),
            (
                "Empty CSV",
                empty_csv,
                (ValueError, IngestionError)
            ),
            (
                "Wrong extension",
                wrong_extension,
                (ValueError, IngestionError)
            ),
            (
                "Malformed CSV",
                malformed_csv,
                (ValueError, IngestionError)
            ),
            (
                "Invalid JSON",
                invalid_json,
                (ValueError, IngestionError)
            ),
            (
                "Empty JSON",
                empty_json,
                (ValueError, IngestionError)
            )
        ]

        for name, path, expected in cases:

            results.append(
                run_test(name, path, expected)
            )

    passed = sum(results)
    failed = len(results) - passed

    print("\nTEST SUMMARY")
    print("------------")
    print("Total:", len(results))
    print("Passed:", passed)
    print("Failed:", failed)

    assert failed == 0, "Some error-handling tests failed"


if __name__ == "__main__":
    main()
