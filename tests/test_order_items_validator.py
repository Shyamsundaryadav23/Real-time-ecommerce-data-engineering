
from pathlib import Path

from ingestion.ingestion_manager import ingest_file
from ingestion.processors.pipeline import process_dataframe
from ingestion.validators.order_items_validator import (
    validate_order_items_dataset
)

from config.order_items_config import ORDER_ITEMS_SCHEMA


PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = PROJECT_ROOT / "data" / "raw"


def main():

    print("\nOLIST ORDER ITEMS VALIDATION TEST")
    print("================================")

    # Load order items
    raw_df = ingest_file(RAW_DIR / "order_items.csv")

    # Load parent datasets
    orders_df = ingest_file(RAW_DIR / "orders.csv")
    products_df = ingest_file(RAW_DIR / "products.csv")
    sellers_df = ingest_file(RAW_DIR / "sellers.csv")

    print("Order items:", len(raw_df))
    print("Orders:", len(orders_df))
    print("Products:", len(products_df))
    print("Sellers:", len(sellers_df))

    # Convert order items using schema
    converted_df, duplicate_df, processing_report = (
        process_dataframe(
            raw_df,
            schema=ORDER_ITEMS_SCHEMA
        )
    )

    # Run business and foreign key validation
    valid_df, rejected_df, summary = (
        validate_order_items_dataset(
            raw_df=raw_df,
            converted_df=converted_df,
            orders_df=orders_df,
            products_df=products_df,
            sellers_df=sellers_df
        )
    )

    print("\nVALIDATION SUMMARY")
    print("------------------")

    print("Total records:", summary["total_records"])
    print("Valid records:", summary["valid_records"])
    print("Rejected records:", summary["rejected_records"])
    print("Exact duplicate records:", len(duplicate_df))

    if not rejected_df.empty:

        print("\nREJECTION REASONS")
        print("-----------------")

        print(
            rejected_df["rejection_reason"]
            .value_counts()
            .to_string()
        )

        print("\nSAMPLE REJECTED RECORDS")
        print("----------------------")

        print(
            rejected_df[
                [
                    "order_id",
                    "product_id",
                    "seller_id",
                    "price",
                    "freight_value",
                    "rejection_reason"
                ]
            ].head(10).to_string(index=False)
        )

    assert (
        len(valid_df) + len(rejected_df)
        == len(converted_df)
    )

    print("\nOrder items validation test passed!")


if __name__ == "__main__":
    main()
