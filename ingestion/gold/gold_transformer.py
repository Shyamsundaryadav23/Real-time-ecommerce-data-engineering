
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from config.schemas.gold_schemas import GOLD_SCHEMAS


class GoldTransformer:
    """Build dimensional and fact tables from Silver datasets."""

    def __init__(self, silver_data: dict[str, DataFrame]):
        self.silver = silver_data

    def _apply_schema(self, df: DataFrame, table_name: str) -> DataFrame:
        """Select columns in schema order and enforce their data types."""
        schema = GOLD_SCHEMAS[table_name]

        return df.select(
            *[
                F.col(field.name).cast(field.dataType).alias(field.name)
                for field in schema.fields
            ]
        )

    def _assert_unique_key(self, df: DataFrame, key_columns: list[str],
                           table_name: str) -> None:
        """Fail if a dimension contains duplicate business keys."""
        duplicates = (
            df.groupBy(*key_columns)
            .count()
            .filter(F.col("count") > 1)
            .limit(1)
            .count()
        )

        if duplicates:
            raise ValueError(
                f"{table_name} contains duplicate keys: {key_columns}"
            )

    def build_dim_customers(self) -> DataFrame:
        df = self.silver["customers"].select(
            "customer_id",
            "customer_unique_id",
            "customer_zip_code_prefix",
            "customer_city",
            "customer_state",
        )

        self._assert_unique_key(df, ["customer_id"], "dim_customers")
        return self._apply_schema(df, "dim_customers")

    def build_dim_products(self) -> DataFrame:
        products = self.silver["products"]
        categories = self.silver["category_translation"]

        # Enrich products with English category names.
        category_lookup = categories.select(
            "product_category_name",
            "product_category_name_english",
        )

        enriched = products.join(
            F.broadcast(category_lookup),
            on="product_category_name",
            how="left",
        )

        # Classify category translation quality.
        enriched = enriched.withColumn(
            "category_translation_status",
            F.when(
                F.col("product_category_name").isNull()
                | (F.trim(F.col("product_category_name")) == ""),
                F.lit("MISSING"),
            ).when(
                F.col("product_category_name_english").isNull(),
                F.lit("UNMATCHED"),
            ).otherwise(F.lit("MATCHED")),
        )

        df = enriched.select(
            "product_id",
            "product_category_name",
            "product_category_name_english",
            "product_name_lenght",
            "product_description_lenght",
            "product_photos_qty",
            "product_weight_g",
            "product_length_cm",
            "product_height_cm",
            "product_width_cm",
            "category_review_status",
            "category_translation_status",
        )

        self._assert_unique_key(df, ["product_id"], "dim_products")

        return self._apply_schema(df, "dim_products")


    def build_dim_sellers(self) -> DataFrame:
        df = self.silver["sellers"].select(
            "seller_id",
            "seller_zip_code_prefix",
            "seller_city",
            "seller_state",
        )

        self._assert_unique_key(df, ["seller_id"], "dim_sellers")
        return self._apply_schema(df, "dim_sellers")

    def build_dim_date(self) -> DataFrame:
        orders = self.silver["orders"]

        date_range = orders.select(
            F.min(F.to_date("order_purchase_timestamp")).alias("min_date"),
            F.max(F.to_date("order_purchase_timestamp")).alias("max_date"),
        ).first()

        if not date_range["min_date"] or not date_range["max_date"]:
            raise ValueError("Cannot build dim_date: purchase dates are empty.")

        dates = (
            self.silver["orders"].sparkSession.range(1)
            .select(
                F.explode(
                    F.sequence(
                        F.lit(date_range["min_date"]),
                        F.lit(date_range["max_date"]),
                        F.expr("INTERVAL 1 DAY"),
                    )
                ).alias("full_date")
            )
        )

        day_of_week = F.dayofweek("full_date")

        df = dates.select(
            F.date_format("full_date", "yyyyMMdd").cast("int").alias("date_key"),
            F.col("full_date"),
            F.year("full_date").alias("year"),
            F.quarter("full_date").alias("quarter"),
            F.month("full_date").alias("month"),
            F.date_format("full_date", "MMMM").alias("month_name"),
            F.dayofmonth("full_date").alias("day"),
            day_of_week.alias("day_of_week"),
            F.date_format("full_date", "EEEE").alias("day_name"),
            day_of_week.isin([1, 7]).alias("is_weekend"),
        )

        return self._apply_schema(df, "dim_date")

    def build_fact_orders(self) -> DataFrame:
        orders = self.silver["orders"]

        purchase_date = F.to_date("order_purchase_timestamp")
        delivered_date = F.to_date("order_delivered_customer_date")

        df = orders.select(
            "order_id",
            "customer_id",
            F.date_format(purchase_date, "yyyyMMdd")
            .cast("int").alias("order_date_key"),
            "order_status",
            "order_purchase_timestamp",
            "order_approved_at",
            "order_delivered_carrier_date",
            "order_delivered_customer_date",
            "order_estimated_delivery_date",
            F.datediff(
                delivered_date, purchase_date
            ).alias("delivery_days"),
            F.datediff(
                F.col("order_estimated_delivery_date"), purchase_date
            ).alias("estimated_delivery_days"),
            F.when(
                F.col("order_delivered_customer_date").isNull()
                | F.col("order_estimated_delivery_date").isNull(),
                F.lit(None).cast("boolean"),
            ).otherwise(
                delivered_date > F.col("order_estimated_delivery_date")
            ).alias("is_delivered_late"),
        )

        return self._apply_schema(df, "fact_orders")

    def build_fact_order_items(self) -> DataFrame:
        items = self.silver["order_items"]

        df = items.select(
            "order_id",
            "order_item_id",
            "product_id",
            "seller_id",
            "shipping_limit_date",
            F.col("price").cast("decimal(14,2)").alias("price"),
            F.col("freight_value")
            .cast("decimal(14,2)").alias("freight_value"),
            (
                F.col("price") + F.col("freight_value")
            ).cast("decimal(14,2)").alias("total_item_amount"),
        )

        return self._apply_schema(df, "fact_order_items")

    def build_fact_payments(self) -> DataFrame:
        df = self.silver["payments"].select(
            "order_id",
            "payment_sequential",
            "payment_type",
            "payment_installments",
            F.col("payment_value").cast("decimal(14,2)").alias(
                "payment_value"
            ),
        )

        return self._apply_schema(df, "fact_payments")

    def build_all(self) -> dict[str, DataFrame]:
        """Build all seven Gold tables."""
        return {
            "dim_customers": self.build_dim_customers(),
            "dim_products": self.build_dim_products(),
            "dim_sellers": self.build_dim_sellers(),
            "dim_date": self.build_dim_date(),
            "fact_orders": self.build_fact_orders(),
            "fact_order_items": self.build_fact_order_items(),
            "fact_payments": self.build_fact_payments(),
        }
