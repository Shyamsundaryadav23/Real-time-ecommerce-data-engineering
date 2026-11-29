
from pathlib import Path

from ingestion.readers.json_reader import read_json_file


def test_standard_json():

    file_path = Path("data/raw/sample_orders.json")

    df = read_json_file(file_path)

    assert len(df) == 3
    assert len(df.columns) == 4

    print("Standard JSON test passed!")


def test_ndjson():

    file_path = Path("data/raw/sample_orders.ndjson")

    df = read_json_file(file_path, lines=True)

    print("\nNDJSON INGESTION TEST")
    print("--------------------")

    print("Rows:", len(df))
    print("Columns:", len(df.columns))
    print("\nData:")
    print(df)

    assert len(df) == 4
    assert len(df.columns) == 4

    print("\nNDJSON ingestion test passed!")


if __name__ == "__main__":

    test_standard_json()
    test_ndjson()

    print("\nAll JSON tests passed!")
