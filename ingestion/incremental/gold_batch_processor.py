
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import SparkSession

from config.schemas.gold_schemas import GOLD_SCHEMAS
from ingestion.gold.gold_transformer import GoldTransformer


PROJECT_ROOT = Path(__file__).resolve().parents[2]

SILVER_INCREMENTAL_DIR = (
    PROJECT_ROOT / "data" / "silver" / "incremental"
)

GOLD_DIMENSION_DIR = PROJECT_ROOT / "data" / "gold"


class IncrementalGoldProcessor:
    """Transform and validate incremental Silver batches into Gold facts."""

    def __init__(self, spark: SparkSession, batch_name: str):
        if not batch_name.startswith("batch_"):
            raise ValueError(f"Invalid batch name: {batch_name}")

        self.spark = spark
        self.batch_name = batch_name

        self.silver_path = SILVER_INCREMENTAL_DIR / batch_name

        self.dimension_names = [
            "dim_customers",
            "dim_products",
            "dim_sellers",
            "dim_date",
        ]

        self.fact_names = [
            "fact_orders",
            "fact_order_items",
            "fact_payments",
        ]

    def _read_silver_batch(self) -> dict[str, DataFrame]:
        datasets = ["orders", "order_items", "payments"]

        silver = {}

        for name in datasets:
            path = self.silver_path / name

            if not path.exists():
                raise FileNotFoundError(
                    f"Silver dataset missing: {path}"
                )

            silver[name] = self.spark.read.parquet(str(path))

            print(
                f"READ SILVER | {name} | "
                f"{silver[name].count()} rows"
            )

        return silver

    def _read_dimensions(self) -> dict[str, DataFrame]:
        dimensions = {}

        for name in self.dimension_names:
            path = GOLD_DIMENSION_DIR / name

            if not path.exists():
                raise FileNotFoundError(
                    f"Gold dimension missing: {path}"
                )

            dimensions[name] = self.spark.read.parquet(str(path))

            print(
                f"READ DIMENSION | {name} | "
                f"{dimensions[name].count()} rows"
            )

        return dimensions

    def _validate_unique(
        self,
        df: DataFrame,
        columns: list[str],
        table_name: str,
    ) -> None:

        duplicates = (
            df.groupBy(*columns)
            .count()
            .filter(F.col("count") > 1)
            .limit(1)
            .count()
        )

        if duplicates:
            raise ValueError(
                f"Duplicate keys in {table_name}: {columns}"
            )

    def _validate_not_null(
        self,
        df: DataFrame,
        columns: list[str],
        table_name: str,
    ) -> None:

        condition = None

        for column in columns:
            check = F.col(column).isNull()

            condition = (
                check if condition is None
                else condition | check
            )

        invalid = df.filter(condition).limit(1).count()

        if invalid:
            raise ValueError(
                f"Null key found in {table_name}: {columns}"
            )

    def _validate_foreign_key(
        self,
        source: DataFrame,
        source_column: str,
        target: DataFrame,
        target_column: str,
        description: str,
    ) -> None:

        source_keys = (
            source.select(F.col(source_column).alias("_key"))
            .filter(F.col("_key").isNotNull())
            .distinct()
        )

        target_keys = (
            target.select(F.col(target_column).alias("_key"))
            .filter(F.col("_key").isNotNull())
            .distinct()
        )

        orphan_count = (
            source_keys.join(
                target_keys,
                on="_key",
                how="left_anti",
            ).count()
        )

        if orphan_count:
            raise ValueError(
                f"{description}: {orphan_count} orphan keys"
            )

        print(f"FOREIGN KEY PASS | {description}")

    def _validate_schema(
        self,
        df: DataFrame,
        table_name: str,
    ) -> None:

        expected = [
            field.name
            for field in GOLD_SCHEMAS[table_name].fields
        ]

        if df.columns != expected:
            raise ValueError(
                f"Schema mismatch for {table_name}. "
                f"Expected {expected}, got {df.columns}"
            )

        print(f"SCHEMA PASS | {table_name}")

    def _validate_facts(
        self,
        facts: dict[str, DataFrame],
        dimensions: dict[str, DataFrame],
    ) -> None:

        orders = facts["fact_orders"]
        items = facts["fact_order_items"]
        payments = facts["fact_payments"]

        # Primary/business key validation.
        self._validate_not_null(
            orders, ["order_id"], "fact_orders"
        )
        self._validate_unique(
            orders, ["order_id"], "fact_orders"
        )

        self._validate_not_null(
            items,
            ["order_id", "order_item_id"],
            "fact_order_items",
        )
        self._validate_unique(
            items,
            ["order_id", "order_item_id"],
            "fact_order_items",
        )

        self._validate_not_null(
            payments,
            ["order_id", "payment_sequential"],
            "fact_payments",
        )
        self._validate_unique(
            payments,
            ["order_id", "payment_sequential"],
            "fact_payments",
        )

        # Orders -> dimensions.
        self._validate_foreign_key(
            orders,
            "customer_id",
            dimensions["dim_customers"],
            "customer_id",
            "fact_orders.customer_id -> dim_customers",
        )

        self._validate_foreign_key(
            orders,
            "order_date_key",
            dimensions["dim_date"],
            "date_key",
            "fact_orders.order_date_key -> dim_date",
        )

        # Order items -> dimensions and batch orders.
        self._validate_foreign_key(
            items,
            "product_id",
            dimensions["dim_products"],
            "product_id",
            "fact_order_items.product_id -> dim_products",
        )

        self._validate_foreign_key(
            items,
            "seller_id",
            dimensions["dim_sellers"],
            "seller_id",
            "fact_order_items.seller_id -> dim_sellers",
        )

        self._validate_foreign_key(
            items,
            "order_id",
            orders,
            "order_id",
            "fact_order_items.order_id -> fact_orders",
        )

        # Payments -> batch orders.
        self._validate_foreign_key(
            payments,
            "order_id",
            orders,
            "order_id",
            "fact_payments.order_id -> fact_orders",
        )

        # Schema validation.
        for name, df in facts.items():
            self._validate_schema(df, name)

    def process(self) -> dict[str, DataFrame]:
        print("\n" + "=" * 65)
        print(f"INCREMENTAL GOLD PROCESSING: {self.batch_name}")
        print("=" * 65)

        silver = self._read_silver_batch()
        dimensions = self._read_dimensions()

        # Reuse existing Gold transformation methods.
        transformer = GoldTransformer(silver)

        facts = {
            "fact_orders": transformer.build_fact_orders(),
            "fact_order_items": transformer.build_fact_order_items(),
            "fact_payments": transformer.build_fact_payments(),
        }

        self._validate_facts(facts, dimensions)

        print("\nINCREMENTAL GOLD SUMMARY")

        for name, df in facts.items():
            print(f"{name}: {df.count()} rows")

        print("\nALL INCREMENTAL GOLD VALIDATIONS PASSED")

        return facts
