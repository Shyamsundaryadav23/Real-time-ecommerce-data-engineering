
import json
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.storagelevel import StorageLevel

from ingestion.incremental.silver_batch_reader import (
    IncrementalSilverReader
)
from ingestion.incremental.silver_batch_writer import (
    IncrementalSilverWriter
)
from ingestion.incremental.silver_batch_tracker import (
    SilverBatchTracker
)
from ingestion.silver.silver_transformer import (
    SilverTransformer
)


PROJECT_ROOT = Path(__file__).resolve().parents[2]

REPORT_DIR = PROJECT_ROOT / "logs" / "incremental_silver"
REPORT_DIR.mkdir(parents=True, exist_ok=True)

DATASETS = [
    "orders",
    "order_items",
    "payments",
    "reviews"
]

BATCH_NAME = "batch_04"


def main():

    spark = (
        SparkSession.builder
        .appName(f"Olist-Incremental-Silver-{BATCH_NAME}")
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    tracker = SilverBatchTracker()
    transformer = SilverTransformer()

    report = {
        "pipeline": "Olist Incremental Silver Pipeline",
        "batch": BATCH_NAME,
        "started_at": datetime.now(timezone.utc).isoformat(),
        "datasets": {},
        "status": "running"
    }

    tracking_started = False

    try:

        # 1. Validate Bronze batch and previous Silver status
        batch_record = tracker.get_batch(BATCH_NAME)

        if batch_record["status"] != "SUCCESS":
            raise ValueError(
                "Bronze batch must be SUCCESS before Silver processing"
            )

        silver_status = batch_record.get(
            "silver_status",
            "NOT_STARTED"
        )

        if silver_status == "SUCCESS":
            raise ValueError(
                f"{BATCH_NAME} already completed Silver processing"
            )

        if silver_status == "RUNNING":
            raise ValueError(
                f"{BATCH_NAME} is already RUNNING. "
                "Inspect manifest and staging directory before retrying."
            )

        # 2. Mark Silver processing as started
        tracker.update_status(
            BATCH_NAME,
            "RUNNING"
        )

        tracking_started = True

        # 3. Initialize reader and staging writer
        reader = IncrementalSilverReader(spark)

        writer = IncrementalSilverWriter(BATCH_NAME)

        # 4. Read the four Bronze datasets
        datasets = reader.read_batch(BATCH_NAME)

        if set(datasets.keys()) != set(DATASETS):
            raise ValueError(
                f"Unexpected datasets: {list(datasets.keys())}"
            )

        # 5. Transform and write each dataset
        for name in DATASETS:

            df = datasets[name]

            print(f"\nProcessing {BATCH_NAME} | {name}")

            df = transformer.standardize_text(df)

            if name == "reviews":

                df = transformer.flag_duplicate_reviews(df)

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

            elif name == "orders":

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

            df = transformer.add_metadata(df, name)

            df = df.persist(StorageLevel.MEMORY_AND_DISK)

            try:

                row_count = df.count()

                result = writer.write_dataset(
                    df,
                    name
                )

                report["datasets"][name] = {
                    "rows_written": row_count,
                    "format": result["format"],
                    "compression": result["compression"],
                    "path": result["path"],
                    "status": result["status"]
                }

                print(
                    f"SUCCESS | {name} | "
                    f"{row_count:,} rows written"
                )

            finally:
                df.unpersist()

        # 6. Publish only after all four datasets succeed
        published_path = writer.publish_batch()

        report["published_path"] = str(published_path)

        # 7. Record successful completion in the manifest
        row_counts = {
            name: details["rows_written"]
            for name, details in report["datasets"].items()
        }

        tracker.update_status(
            BATCH_NAME,
            "SUCCESS",
            rows=row_counts
        )

        report["status"] = "success"

    except Exception as exc:

        report["status"] = "failed"
        report["error"] = str(exc)

        if tracking_started:

            try:
                tracker.update_status(
                    BATCH_NAME,
                    "FAILED",
                    error=str(exc)
                )

            except Exception as tracking_error:

                report["tracking_error"] = str(tracking_error)

        raise

    finally:

        report["finished_at"] = datetime.now(
            timezone.utc
        ).isoformat()

        report_path = (
            REPORT_DIR
            / f"{BATCH_NAME}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
        )

        with open(report_path, "w", encoding="utf-8") as file:
            json.dump(report, file, indent=4)

        print(f"\nIncremental Silver status: {report['status']}")
        print(f"Report: {report_path}")

        spark.stop()


if __name__ == "__main__":
    main()
