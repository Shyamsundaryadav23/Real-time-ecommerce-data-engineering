
from pathlib import Path

from ingestion.aws.s3_uploader import S3Uploader
from ingestion.metadata.manifest_manager import ManifestManager
from ingestion.utils.logger import get_logger


PROJECT_ROOT = Path(__file__).resolve().parents[2]

SOURCE_BATCH_DIR = (
    PROJECT_ROOT
    / "data"
    / "incremental"
    / "source_batches"
)

MANIFEST_PATH = (
    PROJECT_ROOT
    / "ingestion"
    / "metadata"
    / "ingestion_manifest.json"
)

BUCKET_NAME = "olist-ecommerce-data-lake-2026"
REGION_NAME = "ap-south-1"
BRONZE_PREFIX = "bronze/incremental"

DATASETS = [
    "orders",
    "order_items",
    "payments",
    "reviews"
]

BATCHES = [
    "batch_01",
    "batch_02",
    "batch_03",
    "batch_04"
]

WATERMARK_DATASET = "incremental_orders"


class IncrementalS3Uploader:

    def __init__(self):

        self.logger = get_logger("incremental_s3_ingestion")

        self.uploader = S3Uploader(
            bucket_name=BUCKET_NAME,
            region_name=REGION_NAME,
            profile_name="olist-project"
        )

        self.manifest_manager = ManifestManager(
            MANIFEST_PATH
        )

    def get_batch_files(self, batch_name):

        files = {}

        for dataset in DATASETS:

            file_path = (
                SOURCE_BATCH_DIR
                / dataset
                / f"{batch_name}.csv"
            )

            if not file_path.exists():
                raise FileNotFoundError(
                    f"Missing batch file: {file_path}"
                )

            files[dataset] = file_path

        return files

    def get_batch_checksums(self, files):

        return {
            dataset: self.manifest_manager.calculate_checksum(
                file_path
            )
            for dataset, file_path in files.items()
        }

    def get_batch_watermark(self, orders_file):

        import csv

        latest_timestamp = None

        with open(
            orders_file,
            "r",
            encoding="utf-8-sig",
            newline=""
        ) as file:

            reader = csv.DictReader(file)

            for row in reader:

                timestamp = row.get(
                    "order_purchase_timestamp"
                )

                if timestamp and (
                    latest_timestamp is None
                    or timestamp > latest_timestamp
                ):
                    latest_timestamp = timestamp

        if latest_timestamp is None:
            raise ValueError(
                f"No valid purchase timestamps in {orders_file}"
            )

        return latest_timestamp

    def get_incremental_batch_record(self, batch_name):

        manifest = self.manifest_manager.load_manifest()

        records = manifest.setdefault(
            "incremental_batches",
            []
        )

        for record in records:

            if record["source_batch"] == batch_name:
                return record

        return None

    def save_incremental_batch_record(self, record):

        manifest = self.manifest_manager.load_manifest()

        records = manifest.setdefault(
            "incremental_batches",
            []
        )

        for index, existing in enumerate(records):

            if existing["source_batch"] == record["source_batch"]:
                records[index] = record
                break

        else:
            records.append(record)

        self.manifest_manager.save_manifest(manifest)

    def process_batch(self, batch_name):

        self.logger.info(
            "Starting incremental batch: %s",
            batch_name
        )

        files = self.get_batch_files(batch_name)

        checksums = self.get_batch_checksums(files)

        watermark = self.get_batch_watermark(
            files["orders"]
        )

        previous_record = self.get_incremental_batch_record(
            batch_name
        )

        # Protect previously successful batches from accidental changes.
        if previous_record:

            if previous_record["status"] == "SUCCESS":

                if previous_record["checksums"] != checksums:

                    raise ValueError(
                        f"{batch_name} was already processed "
                        "successfully, but its source files changed."
                    )

                self.logger.info(
                    "SKIPPED BATCH | %s | Already processed",
                    batch_name
                )

                return "SKIPPED"

        # Ensure batches are processed chronologically.
        previous_watermark = (
            self.manifest_manager.get_watermark(
                WATERMARK_DATASET
            )
        )

        if previous_watermark and watermark <= previous_watermark:

            raise ValueError(
                f"Invalid watermark for {batch_name}. "
                f"Current: {watermark}; "
                f"Previous: {previous_watermark}"
            )

        run_batch_id = self.manifest_manager.start_batch()

        batch_record = {
            "source_batch": batch_name,
            "run_batch_id": run_batch_id,
            "status": "RUNNING",
            "checksums": checksums,
            "max_event_timestamp": watermark,
            "started_at": self.manifest_manager.current_timestamp(),
            "completed_at": None,
            "error": None
        }

        self.save_incremental_batch_record(
            batch_record
        )

        successful_uploads = []

        try:

            for dataset, local_path in files.items():

                s3_key = (
                    f"{BRONZE_PREFIX}/"
                    f"{batch_name}/"
                    f"{dataset}.csv"
                )

                self.logger.info(
                    "Uploading %s for %s",
                    dataset,
                    batch_name
                )

                result = self.uploader.upload_file(
                    local_path,
                    s3_key
                )

                self.manifest_manager.record_upload(
                    result=result,
                    dataset=f"{dataset}_{batch_name}",
                    layer="bronze_incremental",
                    batch_id=run_batch_id,
                    checksum=checksums[dataset]
                )

                successful_uploads.append(dataset)

            # Advance watermark only after every file uploaded.
            self.manifest_manager.set_watermark(
                WATERMARK_DATASET,
                watermark
            )

            batch_record["status"] = "SUCCESS"
            batch_record["completed_at"] = (
                self.manifest_manager.current_timestamp()
            )

            self.save_incremental_batch_record(
                batch_record
            )

            self.manifest_manager.update_batch_status(
                run_batch_id,
                "SUCCESS"
            )

            self.logger.info(
                "SUCCESS | %s | %d/%d files uploaded",
                batch_name,
                len(successful_uploads),
                len(DATASETS)
            )

            return "SUCCESS"

        except Exception as error:

            batch_record["status"] = "FAILED"
            batch_record["error"] = str(error)
            batch_record["completed_at"] = (
                self.manifest_manager.current_timestamp()
            )

            self.save_incremental_batch_record(
                batch_record
            )

            self.manifest_manager.update_batch_status(
                run_batch_id,
                "FAILED",
                error=error
            )

            self.logger.exception(
                "Incremental batch failed: %s",
                batch_name
            )

            raise

    def run(self):

        print("\nINCREMENTAL S3 INGESTION")
        print("=" * 50)

        results = {
            "SUCCESS": 0,
            "SKIPPED": 0,
            "FAILED": 0
        }

        for batch_name in BATCHES:

            try:

                status = self.process_batch(batch_name)

                results[status] += 1

            except Exception:

                results["FAILED"] += 1

                print(
                    f"\nStopping ingestion after failure: "
                    f"{batch_name}"
                )

                break

        print("\nINCREMENTAL INGESTION SUMMARY")
        print("=" * 50)

        print("Successful batches:", results["SUCCESS"])
        print("Skipped batches:", results["SKIPPED"])
        print("Failed batches:", results["FAILED"])

        return results


def main():

    uploader = IncrementalS3Uploader()

    results = uploader.run()

    if results["FAILED"] > 0:
        raise RuntimeError(
            "One or more incremental batches failed."
        )


if __name__ == "__main__":
    main()
