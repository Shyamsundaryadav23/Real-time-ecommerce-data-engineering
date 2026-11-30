from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from config.schemas.gold_schemas import FACT_ORDERS_SCHEMA


PROJECT_ROOT = Path(__file__).resolve().parents[2]

SILVER_PATH = (
    PROJECT_ROOT / "data" / "silver" / "streaming" / "orders"
)

GOLD_PATH = (
    PROJECT_ROOT / "data" / "gold" / "streaming" / "fact_orders"
)


def main():
    spark = (
        SparkSession.builder
        .appName("EcommerceStreamingGold")
        .config("spark.sql.session.timeZone", "UTC")
        .master("local[2]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        print("\n========== STREAMING GOLD TRANSFORMATION ==========")

        silver = spark.read.parquet(str(SILVER_PATH))

        purchase_date = F.to_date("order_purchase_timestamp")
        delivered_date = F.to_date("order_delivered_customer_date")

        gold = silver.select(
            F.col("order_id"),
            F.col("customer_id"),
            F.date_format(purchase_date, "yyyyMMdd")
             .cast("int").alias("order_date_key"),
            F.col("order_status"),
            F.col("order_purchase_timestamp"),
            F.col("order_approved_at"),
            F.col("order_delivered_carrier_date"),
            F.col("order_delivered_customer_date"),
            F.col("order_estimated_delivery_date"),
            F.datediff(
                delivered_date, purchase_date
            ).cast("int").alias("delivery_days"),
            F.datediff(
                F.col("order_estimated_delivery_date"),
                purchase_date
            ).cast("int").alias("estimated_delivery_days"),
            F.when(
                F.col("order_delivered_customer_date").isNull()
                | F.col("order_estimated_delivery_date").isNull(),
                F.lit(None).cast("boolean"),
            ).otherwise(
                delivered_date > F.col("order_estimated_delivery_date")
            ).alias("is_delivered_late"),
        )

        # Apply the historical Gold column order and data types
        gold = gold.select(*[
            F.col(field.name).cast(field.dataType).alias(field.name)
            for field in FACT_ORDERS_SCHEMA.fields
        ])

        total = gold.count()
        distinct_orders = gold.select("order_id").distinct().count()
        null_keys = gold.filter(F.col("order_id").isNull()).count()

        if total != distinct_orders:
            raise ValueError("Duplicate order_id values found")

        if null_keys:
            raise ValueError("Null order_id values found")

        # Validate column names and data types
        expected_schema = [
            (field.name, field.dataType.simpleString())
            for field in FACT_ORDERS_SCHEMA.fields
        ]

        actual_schema = [
            (field.name, field.dataType.simpleString())
            for field in gold.schema.fields
        ]

        if actual_schema != expected_schema:
            raise ValueError(
                f"Gold schema mismatch.\nExpected: {expected_schema}"
                f"\nActual: {actual_schema}"
            )

        GOLD_PATH.parent.mkdir(parents=True, exist_ok=True)

        gold.write.mode("overwrite").parquet(str(GOLD_PATH))

        print("\n========== STREAMING GOLD VALIDATION ==========")
        print("Total orders:", total)
        print("Distinct orders:", distinct_orders)
        print("Null order IDs:", null_keys)
        print("Schema validation: PASSED")
        print("Gold output:", GOLD_PATH)

        gold.printSchema()
        gold.show(5, truncate=False)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
