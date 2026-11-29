
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


class SilverTransformer:

    @staticmethod
    def standardize_text(df: DataFrame) -> DataFrame:
        """
        Trim whitespace from string columns.
        Preserve null values and original text casing.
        """

        for field in df.schema.fields:
            if field.dataType.simpleString() == "string":
                df = df.withColumn(
                    field.name,
                    F.when(
                        F.col(field.name).isNull(),
                        None
                    ).otherwise(F.trim(F.col(field.name)))
                )

        return df

    @staticmethod
    def enrich_products(
        products: DataFrame,
        categories: DataFrame
    ) -> DataFrame:
        """
        Add English category names and translation status.
        Preserve existing category review information.
        """

        category_lookup = categories.select(
            "product_category_name",
            "product_category_name_english"
        )

        result = products.join(
            F.broadcast(category_lookup),
            on="product_category_name",
            how="left"
        )

        result = result.withColumn(
            "category_translation_status",
            F.when(
                F.col("product_category_name").isNull()
                | (F.trim(F.col("product_category_name")) == ""),
                F.lit("MISSING")
            ).when(
                F.col("product_category_name_english").isNull(),
                F.lit("UNMATCHED")
            ).otherwise(F.lit("MATCHED"))
        )

        return result

    @staticmethod
    def flag_duplicate_reviews(df: DataFrame) -> DataFrame:
        """
        Flag repeated review IDs without deleting any records.
        """

        review_window = Window.partitionBy("review_id")

        return (
            df.withColumn(
                "_review_id_count",
                F.count("*").over(review_window)
            )
            .withColumn(
                "duplicate_review_id_flag",
                F.col("_review_id_count") > 1
            )
            .drop("_review_id_count")
        )

    @staticmethod
    def add_metadata(
        df: DataFrame,
        dataset_name: str
    ) -> DataFrame:
        """
        Add Silver processing metadata.
        """

        return (
            df.withColumn(
                "_silver_processed_at",
                F.current_timestamp()
            )
            .withColumn(
                "_silver_dataset",
                F.lit(dataset_name)
            )
            .withColumn(
                "_silver_layer",
                F.lit("silver")
            )
        )
