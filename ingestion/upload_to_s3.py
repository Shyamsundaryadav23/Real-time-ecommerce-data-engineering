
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
    skipped_uploads = []
    changed_uploads = []
    failed_uploads = []

    batch_id = manifest_manager.start_batch()

    logger.info(
        "Starting S3 Bronze ingestion | Batch ID: %s",
        batch_id
    )

    try:

        for filename in CSV_FILES:

            local_path = RAW_DATA_DIR / filename
            s3_key = f"{BRONZE_PREFIX}/{filename}"
            dataset = Path(filename).stem

            try:

                if not local_path.exists():
                    raise FileNotFoundError(
                        f"Source file not found: {local_path}"
                    )

                # Step 1: Calculate current source checksum.
                checksum = manifest_manager.calculate_checksum(
                    local_path
                )

                # Step 2: Retrieve previous successful checksum.
                previous_checksum = (
                    manifest_manager.get_latest_successful_checksum(
                        dataset=dataset,
                        layer="bronze"
                    )
                )

                # Step 3: Skip unchanged files.
                if checksum == previous_checksum:

                    manifest_manager.record_skip(
                        dataset=dataset,
                        file=filename,
                        s3_key=s3_key,
                        checksum=checksum,
                        batch_id=batch_id,
                        layer="bronze"
                    )

                    logger.info(
                        "SKIPPED | %s | File unchanged",
                        filename
                    )

                    skipped_uploads.append(filename)
                    continue

                # Step 4: Mark changed/new files.
                changed_uploads.append(filename)

                logger.info(
                    "CHANGED | %s | Upload required",
                    filename
                )

                # Step 5: Upload changed file to S3.
                result = uploader.upload_file(
                    local_path,
                    s3_key
                )

                # Step 6: Record successful upload metadata.
                manifest_manager.record_upload(
                    result=result,
                    dataset=dataset,
                    layer="bronze",
                    batch_id=batch_id,
                    checksum=checksum
                )

                successful_uploads.append(result)

            except Exception as error:

                logger.error(
                    "Failed to process %s: %s",
                    filename,
                    error
                )

                failed_uploads.append(filename)

        # Step 7: Display ingestion summary.
        print("\nS3 BRONZE INGESTION SUMMARY")
        print("=" * 50)

        print(f"Batch ID: {batch_id}")
        print(f"Total files: {len(CSV_FILES)}")
        print(f"Successful uploads: {len(successful_uploads)}")
        print(f"Skipped uploads: {len(skipped_uploads)}")
        print(f"Changed files: {len(changed_uploads)}")
        print(f"Failed files: {len(failed_uploads)}")

        print("\nSUCCESSFUL UPLOADS")
        for result in successful_uploads:
            print(
                f"SUCCESS | {result['file']} | "
                f"{result['size_bytes']} bytes"
            )

        print("\nSKIPPED FILES")
        for filename in skipped_uploads:
            print(f"SKIPPED | {filename}")

        print("\nFAILED FILES")
        for filename in failed_uploads:
            print(f"FAILED | {filename}")

        # Step 8: Mark batch status.
        if failed_uploads:

            raise RuntimeError(
                f"{len(failed_uploads)} file(s) failed to process"
            )

        manifest_manager.update_batch_status(
            batch_id,
            "SUCCESS"
        )

        logger.info(
            "S3 Bronze ingestion completed successfully | "
            "Batch ID: %s",
            batch_id
        )

    except Exception as error:

        manifest_manager.update_batch_status(
            batch_id,
            "FAILED",
            error=error
        )

        logger.exception(
            "Bronze ingestion batch failed"
        )

        raise


if __name__ == "__main__":
    main()
