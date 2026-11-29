
from pathlib import Path

from ingestion.aws.s3_uploader import S3Uploader
from ingestion.utils.logger import get_logger
from ingestion.metadata.manifest_manager import ManifestManager


PROJECT_ROOT = Path(__file__).resolve().parent.parent
RAW_DATA_DIR = PROJECT_ROOT / "data" / "raw"
manifest_manager = ManifestManager(
    PROJECT_ROOT / "ingestion" / "metadata" / "ingestion_manifest.json"
)

BUCKET_NAME = "olist-ecommerce-data-lake-2026"
BRONZE_PREFIX = "bronze"

CSV_FILES = [
    "customers.csv",
    "orders.csv",
    "order_items.csv",
    "payments.csv",
    "products.csv",
    "sellers.csv",
    "reviews.csv",
    "geolocation.csv",
    "category_translation.csv"
]


def main():

    logger = get_logger("s3_ingestion")

    uploader = S3Uploader(
        bucket_name=BUCKET_NAME,
        region_name="ap-south-1",
        profile_name="olist-project"
    )

    successful_uploads = []
    failed_uploads = []

    logger.info("Starting S3 Bronze ingestion")

    for filename in CSV_FILES:
        local_path = RAW_DATA_DIR / filename
        s3_key = f"{BRONZE_PREFIX}/{filename}"

        try:
            result = uploader.upload_file(
                local_path,
                s3_key
            )

            manifest_manager.record_upload(
                result=result,
                dataset=Path(filename).stem,
                layer="bronze"
            )

            successful_uploads.append(result)

        except Exception as error:
            logger.error(
                "Failed to upload %s: %s",
                filename,
                error
            )

            failed_uploads.append(filename)

    print("\nS3 BRONZE INGESTION SUMMARY")
    print("=" * 40)
    print(f"Total files: {len(CSV_FILES)}")
    print(f"Successful: {len(successful_uploads)}")
    print(f"Failed: {len(failed_uploads)}")

    for result in successful_uploads:
        print(
            f"SUCCESS | {result['file']} | "
            f"{result['size_bytes']} bytes"
        )

    for filename in failed_uploads:
        print(f"FAILED  | {filename}")

    if failed_uploads:
        raise SystemExit(1)

    logger.info("S3 Bronze ingestion completed successfully")


if __name__ == "__main__":
    main()
