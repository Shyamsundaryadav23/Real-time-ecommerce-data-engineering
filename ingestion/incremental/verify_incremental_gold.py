
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


PROJECT_ROOT = Path(__file__).resolve().parents[2]
GOLD_DIR = PROJECT_ROOT / "data" / "gold" / "incremental"

BATCHES = ["batch_01", "batch_02", "batch_03", "batch_04"]

EXPECTED = {
    "fact_orders": 98059,
    "fact_order_items": 111049,
    "fact_payments": 102452,
}

KEYS = {
    "fact_orders": ["order_id"],
    "fact_order_items": ["order_id", "order_item_id"],
    "fact_payments": ["order_id", "payment_sequential"],
}


def main():
    spark = (
        SparkSession.builder
        .appName("Incremental Gold Verification")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    all_passed = True

    try:
        print("\n" + "=" * 65)
        print("INCREMENTAL GOLD RECONCILIATION")
        print("=" * 65)

        for table_name, expected_count in EXPECTED.items():
            combined_df = None
            reference_schema = None

            print(f"\nTABLE: {table_name}")
            print("-" * 50)

            for batch in BATCHES:
                path = GOLD_DIR / batch / table_name

                if not path.exists():
                    print(f"FAIL | Missing: {path}")
                    all_passed = False
                    continue

                df = spark.read.parquet(str(path))
                count = df.count()

                print(f"{batch}: {count:,} rows")

                if reference_schema is None:
                    reference_schema = df.schema
                elif df.schema != reference_schema:
                    print(f"FAIL | Schema mismatch in {batch}")
                    all_passed = False

                combined_df = (
                    df if combined_df is None
                    else combined_df.unionByName(df)
                )

            if combined_df is None:
                all_passed = False
                continue

            actual_count = combined_df.count()

            print(f"Combined rows: {actual_count:,}")
            print(f"Expected rows: {expected_count:,}")

            if actual_count != expected_count:
                print("FAIL | Row count mismatch")
                all_passed = False
            else:
                print("PASS | Row count reconciliation")

            key_columns = KEYS[table_name]

            duplicate_count = (
                combined_df
                .groupBy(*key_columns)
                .count()
                .filter(F.col("count") > 1)
                .count()
            )

            if duplicate_count == 0:
                print("PASS | No duplicate business keys")
            else:
                print(f"FAIL | Duplicate key groups: {duplicate_count}")
                all_passed = False

        print("\n" + "=" * 65)

        if all_passed:
            print("ALL INCREMENTAL GOLD RECONCILIATION CHECKS PASSED")
        else:
            print("INCREMENTAL GOLD RECONCILIATION FAILED")

        print("=" * 65)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
