
import json
from datetime import datetime, timezone
from pathlib import Path

from ingestion.aws.s3_uploader import S3Uploader
from ingestion.utils.logger import get_logger


PROJECT_ROOT = Path(__file__).resolve().parents[2]
SILVER_DIR = PROJECT_ROOT / "data" / "silver"

BUCKET_NAME = "olist-ecommerce-data-lake-2026"
SILVER_PREFIX = "silver"

DATASETS = [
    "customers",
    "orders",
    "order_items",
    "payments",
    "products",
    "reviews",
    "sellers",
    "geolocation",
    "category_translation"
]


class SilverS3Uploader:
    """Upload and verify Silver Parquet datasets in Amazon S3."""

    def __init__(self):
        self.logger = get_logger("silver_s3_uploader")

        self.uploader = S3Uploader(
            bucket_name=BUCKET_NAME,
            region_name="ap-south-1",
            profile_name="olist-project"
        )

    def upload_dataset(self, dataset_name):
        dataset_path = SILVER_DIR / dataset_name

        if not dataset_path.exists():
            raise FileNotFoundError(
                f"Silver dataset not found: {dataset_path}"
            )

        parquet_files = sorted(
            dataset_path.rglob("*.parquet")
        )

        if not parquet_files:
            raise RuntimeError(
                f"No Parquet files found for {dataset_name}"
            )

        results = []

        for local_file in parquet_files:
            relative_path = local_file.relative_to(SILVER_DIR)

            # Preserve Spark partition directories.
            s3_key = (
                f"{SILVER_PREFIX}/"
                f"{relative_path.as_posix()}"
            )

            result = self.uploader.upload_file(
                local_file,
                s3_key
            )

            results.append(result)

        return {
            "dataset": dataset_name,
            "files": len(results),
            "size_bytes": sum(
                item["size_bytes"] for item in results
            ),
            "status": "SUCCESS",
            "objects": results
        }

    def run(self):
        self.logger.info("Starting Silver S3 upload")

        successful = []
        failed = []

        for dataset in DATASETS:
            try:
                result = self.upload_dataset(dataset)
                successful.append(result)

                self.logger.info(
                    "SUCCESS | %s | %s files | %s bytes",
                    dataset,
                    result["files"],
                    result["size_bytes"]
                )

            except Exception as error:
                self.logger.exception(
                    "Failed to upload dataset: %s",
                    dataset
                )

                failed.append({
                    "dataset": dataset,
                    "error": str(error)
                })

        report = {
            "layer": "silver",
            "bucket": BUCKET_NAME,
            "prefix": SILVER_PREFIX,
            "region": "ap-south-1",
            "uploaded_at": datetime.now(
                timezone.utc
            ).isoformat(),
            "successful_datasets": len(successful),
            "failed_datasets": len(failed),
            "datasets": successful,
            "failures": failed
        }

        report_dir = PROJECT_ROOT / "logs" / "silver"
        report_dir.mkdir(parents=True, exist_ok=True)

        report_path = report_dir / (
            "silver_s3_upload_report_"
            + datetime.now(timezone.utc).strftime(
                "%Y%m%d_%H%M%S"
            )
            + ".json"
        )

        with report_path.open(
            "w",
            encoding="utf-8"
        ) as file:
            json.dump(report, file, indent=4)

        print("\nSILVER S3 UPLOAD SUMMARY")
        print("=" * 45)
        print(f"Datasets: {len(DATASETS)}")
        print(f"Successful: {len(successful)}")
        print(f"Failed: {len(failed)}")

        total_files = sum(
            item["files"] for item in successful
        )

        total_bytes = sum(
            item["size_bytes"] for item in successful
        )

        print(f"Parquet files uploaded: {total_files}")
        print(
            f"Total uploaded size: "
            f"{total_bytes / (1024 * 1024):.2f} MB"
        )

        print(f"Report: {report_path}")

        if failed:
            for item in failed:
                print(
                    f"FAILED | {item['dataset']} | "
                    f"{item['error']}"
                )

            raise SystemExit(1)

        print("\nALL SILVER DATASETS UPLOADED SUCCESSFULLY")


def main():
    uploader = SilverS3Uploader()
    uploader.run()


if __name__ == "__main__":
    main()
