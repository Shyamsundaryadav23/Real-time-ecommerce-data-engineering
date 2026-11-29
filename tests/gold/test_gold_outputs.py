
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from config.schemas.gold_schemas import GOLD_SCHEMAS


PROJECT_ROOT = Path(__file__).resolve().parents[2]
GOLD_DIR = PROJECT_ROOT / "data" / "gold"

REJECTED_DIR = PROJECT_ROOT / "data" / "rejected"

EXPECTED_ORPHAN_ORDER_ITEM_ROWS = 1601
EXPECTED_ORPHAN_PAYMENT_ROWS = 1432

EXPECTED_ORPHAN_ORDER_IDS = 1382
EXPECTED_ORPHAN_PAYMENT_ORDER_IDS = 1381

SPECIAL_REJECTED_ORDER_ID = "744bade1fcf9ff3f31d860ace076d422"

EXPECTED_COUNTS = {
    "dim_customers": 99441,
    "dim_products": 32951,
    "dim_sellers": 3095,
    "dim_date": 774,
    "fact_orders": 98059,
    "fact_order_items": 112650,
    "fact_payments": 103884,
}


def check_unique(df, columns, name):
    duplicates = (
        df.groupBy(*columns)
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .count()
    )
    assert duplicates == 0, f"{name}: duplicate key {columns}"
    print(f"PASS | {name} uniqueness")


def check_not_null(df, columns, name):
    condition = None

    for column in columns:
        current = F.col(column).isNull()
        condition = current if condition is None else condition | current

    invalid = df.filter(condition).limit(1).count()
    assert invalid == 0, f"{name}: null key {columns}"
    print(f"PASS | {name} non-null keys")


def check_foreign_key(child, child_column, parent, parent_column, name):
    child_keys = (
        child.select(F.col(child_column).alias("key"))
        .filter(F.col("key").isNotNull())
        .distinct()
    )

    parent_keys = (
        parent.select(F.col(parent_column).alias("key"))
        .filter(F.col("key").isNotNull())
        .distinct()
    )

    missing = child_keys.join(parent_keys, "key", "left_anti").count()

    assert missing == 0, (
        f"{name}: {missing} unmatched foreign-key values"
    )
    print(f"PASS | {name} referential integrity")

def check_rejected_order_reconciliation(spark, tables):
    print("\nREJECTED ORDER RECONCILIATION")
    print("-" * 55)

    order_files = list(REJECTED_DIR.rglob("orders_rejected_*.csv"))
    payment_files = list(REJECTED_DIR.rglob("payments_rejected_*.csv"))

    assert order_files, "No rejected order files found"
    assert payment_files, "No rejected payment files found"

    rejected_orders = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .csv([str(path) for path in order_files])
        .select("order_id")
        .filter(F.col("order_id").isNotNull())
        .distinct()
    )

    rejected_payments = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .csv([str(path) for path in payment_files])
    )

    # Identify order items whose parent order is absent from fact_orders.
    orphan_order_items = tables["fact_order_items"].join(
        tables["fact_orders"].select("order_id"),
        on="order_id",
        how="left_anti",
    )

    orphan_item_rows = orphan_order_items.count()
    orphan_item_order_ids = orphan_order_items.select("order_id").distinct()

    assert orphan_item_rows == EXPECTED_ORPHAN_ORDER_ITEM_ROWS, (
        f"Expected {EXPECTED_ORPHAN_ORDER_ITEM_ROWS} orphan order items, "
        f"found {orphan_item_rows}"
    )

    assert orphan_item_order_ids.count() == EXPECTED_ORPHAN_ORDER_IDS

    unexplained_item_ids = orphan_item_order_ids.join(
        rejected_orders,
        on="order_id",
        how="left_anti",
    ).count()

    assert unexplained_item_ids == 0, (
        f"{unexplained_item_ids} orphan order-item IDs "
        "are not present in rejected orders"
    )

    print(
        f"PASS | Order items | {orphan_item_rows} orphan rows "
        f"| {orphan_item_order_ids.count()} rejected orders reconciled"
    )

    # Identify payments whose parent order is absent from fact_orders.
    orphan_payments = tables["fact_payments"].join(
        tables["fact_orders"].select("order_id"),
        on="order_id",
        how="left_anti",
    )

    orphan_payment_rows = orphan_payments.count()
    orphan_payment_order_ids = orphan_payments.select("order_id").distinct()

    assert orphan_payment_rows == EXPECTED_ORPHAN_PAYMENT_ROWS, (
        f"Expected {EXPECTED_ORPHAN_PAYMENT_ROWS} orphan payments, "
        f"found {orphan_payment_rows}"
    )

    assert (
        orphan_payment_order_ids.count()
        == EXPECTED_ORPHAN_PAYMENT_ORDER_IDS
    )

    unexplained_payment_ids = orphan_payment_order_ids.join(
        rejected_orders,
        on="order_id",
        how="left_anti",
    ).count()

    assert unexplained_payment_ids == 0, (
        f"{unexplained_payment_ids} orphan payment IDs "
        "are not present in rejected orders"
    )

    print(
        f"PASS | Payments | {orphan_payment_rows} orphan rows "
        f"| {orphan_payment_order_ids.count()} rejected orders reconciled"
    )

    # Verify the independently rejected payment with zero installments.
    special_payment = (
        rejected_payments
        .filter(
            (F.col("order_id") == SPECIAL_REJECTED_ORDER_ID)
            & (F.col("payment_installments") == "0")
        )
        .select(
            "order_id",
            "payment_sequential",
            "payment_installments",
            "rejection_reason",
        )
        .distinct()
    )

    assert special_payment.count() == 1, (
        "Expected one distinct rejected payment with zero installments"
    )

    print(
        "PASS | Special payment | Zero-installment payment rejection verified"
    )


def main():
    spark = (
        SparkSession.builder
        .appName("GoldDataQualityTests")
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        print("\nGOLD DATA QUALITY VALIDATION")
        print("=" * 55)

        tables = {}

        # 1. Load all Gold tables and validate row counts/schemas.
        for name, expected_count in EXPECTED_COUNTS.items():
            path = str(GOLD_DIR / name)

            assert Path(path).exists(), f"Missing Gold table: {name}"

            df = spark.read.parquet(path)
            tables[name] = df

            actual_count = df.count()
            assert actual_count == expected_count, (
                f"{name}: expected {expected_count}, got {actual_count}"
            )

            expected_columns = [
                field.name for field in GOLD_SCHEMAS[name].fields
            ]

            assert df.columns == expected_columns, (
                f"{name}: schema columns do not match"
            )

            print(f"PASS | {name} | {actual_count} rows | schema")

        # 2. Primary/business key checks.
        check_unique(
            tables["dim_customers"], ["customer_id"], "dim_customers"
        )
        check_unique(
            tables["dim_products"], ["product_id"], "dim_products"
        )
        check_unique(
            tables["dim_sellers"], ["seller_id"], "dim_sellers"
        )
        check_unique(
            tables["dim_date"], ["date_key"], "dim_date"
        )
        check_unique(
            tables["fact_orders"], ["order_id"], "fact_orders"
        )
        check_unique(
            tables["fact_order_items"],
            ["order_id", "order_item_id"],
            "fact_order_items",
        )
        check_unique(
            tables["fact_payments"],
            ["order_id", "payment_sequential"],
            "fact_payments",
        )

        # 3. Required key null checks.
        check_not_null(
            tables["dim_customers"], ["customer_id"], "dim_customers"
        )
        check_not_null(
            tables["dim_products"], ["product_id"], "dim_products"
        )
        check_not_null(
            tables["dim_sellers"], ["seller_id"], "dim_sellers"
        )
        check_not_null(
            tables["dim_date"], ["date_key", "full_date"], "dim_date"
        )
        check_not_null(
            tables["fact_orders"], ["order_id"], "fact_orders"
        )
        check_not_null(
            tables["fact_order_items"],
            ["order_id", "order_item_id"],
            "fact_order_items",
        )
        check_not_null(
            tables["fact_payments"],
            ["order_id", "payment_sequential"],
            "fact_payments",
        )

        # 4. Dimension reference checks.
        check_foreign_key(
            tables["fact_orders"], "customer_id",
            tables["dim_customers"], "customer_id",
            "fact_orders -> dim_customers",
        )

        check_foreign_key(
            tables["fact_orders"], "order_date_key",
            tables["dim_date"], "date_key",
            "fact_orders -> dim_date",
        )

        check_foreign_key(
            tables["fact_order_items"], "product_id",
            tables["dim_products"], "product_id",
            "fact_order_items -> dim_products",
        )

        check_foreign_key(
            tables["fact_order_items"], "seller_id",
            tables["dim_sellers"], "seller_id",
            "fact_order_items -> dim_sellers",
        )
        
        # 5. Reconcile expected orphan records against rejected data.
        check_rejected_order_reconciliation(spark, tables)

        print("\n" + "=" * 55)
        print("ALL GOLD DATA QUALITY TESTS PASSED")

    finally:
        spark.stop()
        
        


if __name__ == "__main__":
    main()
