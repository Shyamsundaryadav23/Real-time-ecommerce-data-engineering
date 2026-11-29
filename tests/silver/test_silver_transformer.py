
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from ingestion.silver.silver_transformer import SilverTransformer


def main():

    spark = (
        SparkSession.builder
        .appName("SilverTransformerTest")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    transformer = SilverTransformer()

    print("\nSILVER TRANSFORMER TESTS")
    print("=" * 60)

    # TEST 1: Text standardization
    sample = spark.createDataFrame(
        [
            ("  Shyam  ", " Pune "),
            ("  Data Engineer ", " Mumbai  ")
        ],
        ["name", "city"]
    )

    cleaned = transformer.standardize_text(sample)

    assert cleaned.first()["name"] == "Shyam"
    assert cleaned.first()["city"] == "Pune"

    print("PASS | Text standardization")

    # TEST 2: Product category enrichment
    products = spark.createDataFrame(
        [
            ("p1", "health_beauty", "PASS", "none"),
            ("p2", None, "REVIEW", "missing"),
            ("p3", "unknown_category", "REVIEW", "unmatched")
        ],
        [
            "product_id",
            "product_category_name",
            "category_review_status",
            "category_review_reason"
        ]
    )

    categories = spark.createDataFrame(
        [
            ("health_beauty", "health and beauty")
        ],
        [
            "product_category_name",
            "product_category_name_english"
        ]
    )

    enriched = transformer.enrich_products(products, categories)

    statuses = {
        row["product_id"]: row["category_translation_status"]
        for row in enriched.collect()
    }

    assert statuses["p1"] == "MATCHED"
    assert statuses["p2"] == "MISSING"
    assert statuses["p3"] == "UNMATCHED"

    assert enriched.count() == products.count()

    print("PASS | Product category enrichment")

    # TEST 3: Duplicate review ID detection
    reviews = spark.createDataFrame(
        [
            ("r1", "o1", 5),
            ("r1", "o2", 4),
            ("r2", "o3", 3)
        ],
        ["review_id", "order_id", "review_score"]
    )

    flagged = transformer.flag_duplicate_reviews(reviews)

    duplicate_count = (
        flagged.filter(F.col("duplicate_review_id_flag"))
        .count()
    )

    assert flagged.count() == 3
    assert duplicate_count == 2

    print("PASS | Duplicate review flagging")

    # TEST 4: Processing metadata
    metadata_df = transformer.add_metadata(
        sample,
        "test_dataset"
    )

    assert "_silver_processed_at" in metadata_df.columns
    assert "_silver_dataset" in metadata_df.columns
    assert "_silver_layer" in metadata_df.columns

    assert metadata_df.first()["_silver_dataset"] == "test_dataset"
    assert metadata_df.first()["_silver_layer"] == "silver"

    print("PASS | Silver processing metadata")

    print("=" * 60)
    print("ALL 4 TRANSFORMATION TESTS PASSED")

    spark.stop()


if __name__ == "__main__":
    main()
