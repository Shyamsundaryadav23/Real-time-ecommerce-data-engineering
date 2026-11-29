from pathlib import Path

from pyspark.sql import SparkSession


PROJECT_ROOT = Path(__file__).resolve().parents[2]
SILVER_DIR = PROJECT_ROOT / "data" / "silver"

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
        .appName("Silver-Output-Validation")
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    passed = 0
    failed = 0

    try:
        print("\nSILVER OUTPUT VALIDATION")
        print("=" * 55)

        for dataset, expected_count in EXPECTED_COUNTS.items():
            path = SILVER_DIR / dataset

            try:
                df = spark.read.parquet(str(path))
                actual_count = df.count()

                if actual_count == expected_count:
                    print(
                        f"PASS | {dataset} | "
                        f"{actual_count:,} rows"
                    )
                    passed += 1
                else:
                    print(
                        f"FAIL | {dataset} | "
                        f"Expected: {expected_count:,} | "
                        f"Actual: {actual_count:,}"
                    )
                    failed += 1

            except Exception as exc:
                print(f"FAIL | {dataset} | {exc}")
                failed += 1

        print("\n" + "=" * 55)
        print(f"Passed: {passed}")
        print(f"Failed: {failed}")

        if failed:
            raise AssertionError("Silver output validation failed")

        print("ALL SILVER OUTPUT CHECKS PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()