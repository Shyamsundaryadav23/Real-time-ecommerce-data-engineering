from pathlib import Path
from pyspark.sql import SparkSession

PROJECT_ROOT = Path(__file__).resolve().parents[2]
SILVER_DIR = PROJECT_ROOT / "data" / "silver"

spark = (
    SparkSession.builder
    .appName("Silver-Schema-Inspection")
    .master("local[1]")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    for dataset in ["products", "reviews", "orders"]:
        print(f"\n{'=' * 60}")
        print(f"SILVER SCHEMA: {dataset.upper()}")
        print("=" * 60)

        df = spark.read.parquet(str(SILVER_DIR / dataset))
        df.printSchema()

        print("Sample records:")
        df.show(3, truncate=False)

finally:
    spark.stop()
    