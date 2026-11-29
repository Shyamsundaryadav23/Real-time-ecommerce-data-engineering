
import json
import logging
from datetime import datetime, timezone

from pyspark.sql import SparkSession

from ingestion.incremental.gold_batch_processor import (
    IncrementalGoldProcessor,
)

from ingestion.incremental.gold_batch_writer import (
    IncrementalGoldWriter,
)


BATCH_NAME = "batch_04"

PROJECT_ROOT = __import__("pathlib").Path(__file__).resolve().parents[2]

REPORT_DIR = PROJECT_ROOT / "logs" / "incremental_gold"


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger("incremental_gold")


def main():

    spark = (
        SparkSession.builder
        .appName(f"IncrementalGold-{BATCH_NAME}")
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    writer = None
    published = False

    report = {
        "batch_name": BATCH_NAME,
        "status": "RUNNING",
        "started_at": datetime.now(timezone.utc).isoformat(),
        "tables": {},
        "error": None,
    }

    try:
        logger.info("Starting Incremental Gold: %s", BATCH_NAME)

        # Step 1: Transform and validate.
        processor = IncrementalGoldProcessor(
            spark,
            BATCH_NAME,
        )

        gold_tables = processor.process()

        # Step 2: Stage validated fact tables.
        writer = IncrementalGoldWriter(BATCH_NAME)

        for table_name, df in gold_tables.items():
            result = writer.write_dataset(df, table_name)
            report["tables"][table_name] = result

        # Step 3: Publish complete batch.
        final_path = writer.publish_batch()
        published = True

        report["output_path"] = str(final_path)
        report["status"] = "SUCCESS"

        logger.info("Incremental Gold completed successfully")

    except Exception as exc:
        report["status"] = "FAILED"
        report["error"] = str(exc)

        logger.exception("Incremental Gold failed")
        raise

    finally:
        report["completed_at"] = datetime.now(timezone.utc).isoformat()

        if writer and not published:
            report["staging_path"] = str(writer.staging_path)

        REPORT_DIR.mkdir(parents=True, exist_ok=True)

        report_path = (
            REPORT_DIR
            / f"{BATCH_NAME}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
        )

        with open(report_path, "w", encoding="utf-8") as file:
            json.dump(report, file, indent=4)

        logger.info("Execution report: %s", report_path)

        spark.stop()


if __name__ == "__main__":
    main()
