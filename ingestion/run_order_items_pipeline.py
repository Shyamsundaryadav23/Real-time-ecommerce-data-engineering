
from pathlib import Path

from ingestion.ingestion_pipeline import run_ingestion_pipeline
from ingestion.ingestion_manager import ingest_file

from ingestion.validators.order_items_validator import (
    validate_order_items_dataset
)

from config.order_items_config import ORDER_ITEMS_SCHEMA


PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = PROJECT_ROOT / "data" / "raw"

ORDER_ITEMS_FILE = RAW_DIR / "order_items.csv"


def main():

    print("\nOLIST ORDER ITEMS INGESTION")
    print("===========================")

    # Load parent datasets
    orders_df = ingest_file(RAW_DIR / "orders.csv")
    products_df = ingest_file(RAW_DIR / "products.csv")
    sellers_df = ingest_file(RAW_DIR / "sellers.csv")

    # Run integrated ingestion pipeline
    result = run_ingestion_pipeline(
        file_path=ORDER_ITEMS_FILE,
        dataset_name="order_items",
        schema=ORDER_ITEMS_SCHEMA,
        range_rules=None,
        custom_validator=validate_order_items_dataset,
        custom_validator_kwargs={
            "orders_df": orders_df,
            "products_df": products_df,
            "sellers_df": sellers_df
        }
    )

    report = result["report"]

    print("\nFINAL SUMMARY")
    print("-------------")

    print("Input rows:", report["input_rows"])
    print("Duplicate rows:", report["duplicate_rows"])
    print(
        "Business validation rejected:",
        report["custom_rejected_rows"]
    )
    print("Valid rows:", report["valid_rows"])
    print("Total rejected:", report["total_rejected_rows"])
    print("Status:", report["status"])

    print("\nProcessed file:", result["valid_file"])
    print("Execution report:", result["report_file"])


if __name__ == "__main__":
    main()
