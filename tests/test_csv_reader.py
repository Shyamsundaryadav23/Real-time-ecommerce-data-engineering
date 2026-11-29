
from pathlib import Path

from ingestion.readers.csv_reader import read_csv_file


def test_read_orders_csv():

    file_path = Path("data/raw/orders.csv")

    df = read_csv_file(file_path)

    print("\nCSV INGESTION TEST")
    print("------------------")

    print("Rows:", len(df))
    print("Columns:", len(df.columns))

    print("\nColumn names:")
    print(df.columns.tolist())

    print("\nFirst five records:")
    print(df.head())

    print("\nData types:")
    print(df.dtypes)

    assert len(df) == 99441
    assert len(df.columns) == 8

    assert all(
        str(dtype) == "string"
        for dtype in df.dtypes
    )

    print("\nCSV READER TEST PASSED")


if __name__ == "__main__":
    test_read_orders_csv()
