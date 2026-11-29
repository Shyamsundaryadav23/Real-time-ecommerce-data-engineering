
import json
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.storagelevel import StorageLevel

from ingestion.silver.silver_reader import SilverDataReader
from ingestion.silver.silver_transformer import SilverTransformer
from ingestion.silver.silver_writer import SilverDataWriter


PROJECT_ROOT = Path(__file__).resolve().parents[2]
REPORT_DIR = PROJECT_ROOT / "logs" / "silver"
REPORT_DIR.mkdir(parents=True, exist_ok=True)


def main():
    spark = (
        SparkSession.builder
        .appName("Olist-Silver-Pipeline")
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    reader = SilverDataReader(spark)
    transformer = SilverTransformer()
    writer = SilverDataWriter()

    report = {
        "pipeline": "Olist Silver Pipeline",
        "started_at": datetime.now(timezone.utc).isoformat(),
        "datasets": {},
        "status": "running"
    }

    try:
        datasets = reader.get_all_datasets()

        # Standardize text in every dataset.
        for name, df in datasets.items():
            datasets[name] = transformer.standardize_text(df)

        # Enrich products using category translations.
        datasets["products"] = transformer.enrich_products(
            datasets["products"],
            datasets["category_translation"]
        )

        # Flag repeated review IDs without dropping records.
        datasets["reviews"] = transformer.flag_duplicate_reviews(
            datasets["reviews"]
        )

        # Add Silver metadata and process each dataset.
        for name, df in datasets.items():

            if name == "orders":
                df = (
                    df
                    .withColumn(
                        "order_purchase_year",
                        F.year("order_purchase_timestamp")
                    )
                    .withColumn(
                        "order_purchase_month",
                        F.month("order_purchase_timestamp")
                    )
                )
                partitions = ["order_purchase_year", "order_purchase_month"]

            elif name == "reviews":
                df = (
                    df
                    .withColumn(
                        "review_creation_year",
                        F.year("review_creation_date")
                    )
                    .withColumn(
                        "review_creation_month",
                        F.month("review_creation_date")
                    )
                )
                partitions = [
                    "review_creation_year",
                    "review_creation_month"
                ]

            else:
                partitions = None

            df = transformer.add_metadata(df, name)
            df = df.persist(StorageLevel.MEMORY_AND_DISK)

            try:
                row_count = df.count()
                result = writer.write_dataset(
                    df,
                    name,
                    partition_columns=partitions
                )

                report["datasets"][name] = {
                    "rows_written": row_count,
                    "format": result["format"],
                    "path": result["path"],
                    "status": result["status"]
                }

                print(
                    f"SUCCESS | {name} | "
                    f"{row_count:,} rows written"
                )

            finally:
                df.unpersist()

        report["status"] = "success"

    except Exception as exc:
        report["status"] = "failed"
        report["error"] = str(exc)
        raise

    finally:
        report["finished_at"] = datetime.now(timezone.utc).isoformat()

        report_path = (
            REPORT_DIR /
            f"silver_run_report_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
        )

        with open(report_path, "w", encoding="utf-8") as file:
            json.dump(report, file, indent=4)

        print(f"\nSilver pipeline status: {report['status']}")
        print(f"Run report: {report_path}")

        spark.stop()


if __name__ == "__main__":
    main()
