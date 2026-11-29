
from pyspark.sql import SparkSession

from ingestion.incremental.gold_batch_processor import (
    IncrementalGoldProcessor,
)


spark = (
    SparkSession.builder
    .appName("IncrementalGoldTest")
    .master("local[*]")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:
    processor = IncrementalGoldProcessor(
        spark=spark,
        batch_name="batch_01",
    )

    gold_tables = processor.process()

    print("\n========== BATCH 01 GOLD RESULTS ==========")

    for name, df in gold_tables.items():
        print(f"{name}: {df.count()} rows")

    print("\nBATCH 01 GOLD TEST COMPLETED")

finally:
    spark.stop()
