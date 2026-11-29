
from pathlib import Path
from datetime import datetime, timezone

from ingestion.readers.csv_reader import read_csv_file


# Project root directory
PROJECT_ROOT = Path(__file__).resolve().parent.parent

# Raw data directory
RAW_DATA_DIR = PROJECT_ROOT / "data" / "raw"


# All nine Olist datasets
CSV_FILES = {
    "customers": "customers.csv",
    "orders": "orders.csv",
    "order_items": "order_items.csv",
    "payments": "payments.csv",
    "products": "products.csv",
    "sellers": "sellers.csv",
    "reviews": "reviews.csv",
    "geolocation": "geolocation.csv",
    "category_translation": "category_translation.csv"
}


def ingest_all_csv_files():

    ingestion_results = {}

    ingestion_start = datetime.now(timezone.utc)

    print("\n====================================")
    print("OLIST CSV INGESTION STARTED")
    print("====================================")

    for dataset_name, file_name in CSV_FILES.items():

        file_path = RAW_DATA_DIR / file_name

        print(f"\nProcessing: {dataset_name}")

        try:

            df = read_csv_file(file_path)

            ingestion_results[dataset_name] = {
                "status": "SUCCESS",
                "rows": len(df),
                "columns": len(df.columns),
                "dataframe": df
            }

            print("Status:", "SUCCESS")
            print("Rows:", len(df))
            print("Columns:", len(df.columns))

        except Exception as error:

            ingestion_results[dataset_name] = {
                "status": "FAILED",
                "error": str(error)
            }

            print("Status:", "FAILED")
            print("Error:", error)

    ingestion_end = datetime.now(timezone.utc)

    duration = (ingestion_end - ingestion_start).total_seconds()

    successful = sum(
        1 for result in ingestion_results.values()
        if result["status"] == "SUCCESS"
    )

    failed = len(ingestion_results) - successful

    print("\n====================================")
    print("INGESTION SUMMARY")
    print("====================================")

    print("Total datasets:", len(ingestion_results))
    print("Successful:", successful)
    print("Failed:", failed)
    print("Duration:", round(duration, 2), "seconds")

    return ingestion_results


if __name__ == "__main__":

    results = ingest_all_csv_files()
