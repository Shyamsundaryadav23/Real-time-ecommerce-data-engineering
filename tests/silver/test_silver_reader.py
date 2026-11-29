
from pyspark.sql import SparkSession

from ingestion.silver.silver_reader import SilverDataReader


EXPECTED_COUNTS = {
    "customers": 99441,
    "orders": 98059,
    "order_items": 112650,
    "payments": 103884,
    "products": 32951,
    "reviews": 99224,
    "sellers": 3095,
    "geolocation": 738332,
    "category_translation": 71,
}


def main():

    spark = (
        SparkSession.builder
        .appName("SilverReaderValidation")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    reader = SilverDataReader(spark)

    print("\nSILVER DATA RECONCILIATION")
    print("=" * 65)

    passed = 0
    failed = 0

    for dataset, expected in EXPECTED_COUNTS.items():

        df = reader.read_dataset(dataset)
        actual = df.count()

        if actual == expected:
            print(f"PASS | {dataset:22} | {actual:,} rows")
            passed += 1
        else:
            print(
                f"FAIL | {dataset:22} | "
                f"Expected: {expected:,} | Actual: {actual:,}"
            )
            failed += 1

    print("=" * 65)
    print(f"Passed: {passed}")
    print(f"Failed: {failed}")

    if failed == 0:
        print("ALL SILVER READER CHECKS PASSED")
    else:
        raise AssertionError("Silver reader reconciliation failed")

    spark.stop()


if __name__ == "__main__":
    main()
