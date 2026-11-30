import logging
from pathlib import Path

from ingestion.aws.s3_uploader import S3Uploader

PROJECT_ROOT = Path(__file__).resolve().parents[2]

SOURCE_DIR = PROJECT_ROOT / "data" / "silver" / "streaming" / "orders"

BUCKET_NAME = "olist-ecommerce-data-lake-2026"
S3_PREFIX = "silver/streaming/orders"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger(__name__)


def main():
    if not SOURCE_DIR.exists():
        raise FileNotFoundError(f"Silver directory not found: {SOURCE_DIR}")

    parquet_files = sorted(SOURCE_DIR.glob("*.parquet"))

    if not parquet_files:
        raise FileNotFoundError("No Parquet files found in Silver directory")

    uploader = S3Uploader(
        bucket_name=BUCKET_NAME,
        region_name="ap-south-1",
        profile_name="olist-project",
    )

    successful = 0
    failed = 0

    for parquet_file in parquet_files:
        s3_key = f"{S3_PREFIX}/{parquet_file.name}"

        try:
            result = uploader.upload_file(parquet_file, s3_key)

            if result["status"] == "SUCCESS":
                successful += 1
                logger.info("SUCCESS: %s", s3_key)
            else:
                failed += 1

        except Exception:
            failed += 1
            logger.exception("FAILED: %s", parquet_file.name)

    print("\n========== SILVER S3 UPLOAD SUMMARY ==========")
    print("Files found:", len(parquet_files))
    print("Successful:", successful)
    print("Failed:", failed)

    if failed:
        raise RuntimeError("Some Silver files failed to upload")


if __name__ == "__main__":
    main()
