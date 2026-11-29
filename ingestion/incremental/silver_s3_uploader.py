
from pathlib import Path

from ingestion.aws.s3_uploader import S3Uploader
from ingestion.metadata.manifest_manager import ManifestManager


PROJECT_ROOT = Path(__file__).resolve().parents[2]

LOCAL_SILVER_DIR = (
    PROJECT_ROOT / "data" / "silver" / "incremental"
)

MANIFEST_PATH = (
    PROJECT_ROOT
    / "ingestion"
    / "metadata"
    / "ingestion_manifest.json"
)

BUCKET_NAME = "olist-ecommerce-data-lake-2026"
REGION_NAME = "ap-south-1"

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

S3_PREFIX = "silver/incremental"


class IncrementalSilverS3Uploader:

    def __init__(self):

        self.uploader = S3Uploader(
            bucket_name=BUCKET_NAME,
            region_name=REGION_NAME,
            profile_name="olist-project"
        )

        self.manifest_manager = ManifestManager(
            MANIFEST_PATH
        )

    def get_batch_record(self, batch_name):

        manifest = self.manifest_manager.load_manifest()

        for record in manifest.get("incremental_batches", []):

            if record["source_batch"] == batch_name:
                return record

        raise ValueError(
            f"Batch not found in manifest: {batch_name}"
        )

    def save_batch_record(self, record):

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
            raise ValueError(
                f"Cannot update unknown batch: "
                f"{record['source_batch']}"
            )

        self.manifest_manager.save_manifest(manifest)

    def get_batch_files(self, batch_name):

        batch_dir = LOCAL_SILVER_DIR / batch_name

        if not batch_dir.is_dir():
            raise FileNotFoundError(
                f"Silver batch directory missing: {batch_dir}"
            )

        files = {}

        for dataset in DATASETS:

            dataset_dir = batch_dir / dataset

            if not dataset_dir.is_dir():
                raise FileNotFoundError(
                    f"Missing dataset directory: {dataset_dir}"
                )

            parquet_files = sorted(
                dataset_dir.rglob("*.parquet")
            )

            if not parquet_files:
                raise FileNotFoundError(
                    f"No Parquet files found: {dataset_dir}"
                )

            files[dataset] = parquet_files

        return files

    def get_batch_checksums(self, files):

        checksums = {}

        for dataset, parquet_files in files.items():

            for file_path in parquet_files:

                relative_path = file_path.relative_to(
                    LOCAL_SILVER_DIR
                    / self.current_batch
                    / dataset
                ).as_posix()

                checksum_key = (
                    f"{dataset}/{relative_path}"
                )

                checksums[checksum_key] = (
                    self.manifest_manager.calculate_checksum(
                        file_path
                    )
                )

        return checksums

    def process_batch(self, batch_name):

        print("\n" + "=" * 65)
        print("INCREMENTAL SILVER S3 UPLOAD:", batch_name)
        print("=" * 65)

        self.current_batch = batch_name

        record = self.get_batch_record(batch_name)

        if record.get("status") != "SUCCESS":
            raise ValueError(
                f"{batch_name} Bronze processing is not successful."
            )

        if record.get("silver_status") != "SUCCESS":
            raise ValueError(
                f"{batch_name} local Silver processing is not successful."
            )

        files = self.get_batch_files(batch_name)

        checksums = self.get_batch_checksums(files)

        previous_status = record.get(
            "silver_s3_status"
        )

        previous_checksums = record.get(
            "silver_s3_checksums"
        )

        # Protect successfully uploaded batches.
        if previous_status == "SUCCESS":

            if previous_checksums != checksums:
                raise ValueError(
                    f"{batch_name} local Parquet files changed "
                    "after successful S3 publication."
                )

            print(
                f"SKIPPED: {batch_name} already uploaded "
                "and checksums match."
            )

            return "SKIPPED"

        # Protect partially uploaded batches from changed source files.
        if previous_checksums and previous_checksums != checksums:

            raise ValueError(
                f"{batch_name} Parquet files changed since "
                "the previous upload attempt. Manual review required."
            )

        run_batch_id = self.manifest_manager.start_batch()

        record["silver_s3_status"] = "RUNNING"
        record["silver_s3_checksums"] = checksums
        record["silver_s3_run_batch_id"] = run_batch_id
        record["silver_s3_started_at"] = (
            self.manifest_manager.current_timestamp()
        )
        record["silver_s3_completed_at"] = None
        record["silver_s3_error"] = None

        self.save_batch_record(record)

        successful_files = []
        uploaded_file_records = []

        try:

            for dataset, parquet_files in files.items():

                for local_path in parquet_files:

                    relative_path = local_path.relative_to(
                        LOCAL_SILVER_DIR / batch_name
                    ).as_posix()

                    s3_key = (
                        f"{S3_PREFIX}/"
                        f"{batch_name}/"
                        f"{relative_path}"
                    )

                    print(
                        f"Uploading {batch_name} | "
                        f"{dataset} | {local_path.name}"
                    )

                    result = self.uploader.upload_file(
                        local_path,
                        s3_key
                    )

                    checksum_key = (
                        f"{dataset}/"
                        + local_path.relative_to(
                            LOCAL_SILVER_DIR
                            / batch_name
                            / dataset
                        ).as_posix()
                    )

                    checksum = checksums[checksum_key]

                    self.manifest_manager.record_upload(
                        result=result,
                        dataset=f"{dataset}_{batch_name}",
                        layer="silver_incremental",
                        batch_id=run_batch_id,
                        checksum=checksum
                    )

                    uploaded_file_records.append({
                        "dataset": dataset,
                        "s3_key": s3_key,
                        "size_bytes": result["size_bytes"],
                        "checksum": checksum
                    })

                    successful_files.append(s3_key)

            record["silver_s3_status"] = "SUCCESS"
            record["silver_s3_files"] = uploaded_file_records
            record["silver_s3_completed_at"] = (
                self.manifest_manager.current_timestamp()
            )
            record["silver_s3_error"] = None

            self.save_batch_record(record)

            self.manifest_manager.update_batch_status(
                run_batch_id,
                "SUCCESS"
            )

            print("\nBATCH UPLOAD SUCCESS")
            print("Files uploaded:", len(successful_files))

            return "SUCCESS"

        except Exception as error:

            record["silver_s3_status"] = "FAILED"
            record["silver_s3_files"] = uploaded_file_records
            record["silver_s3_completed_at"] = (
                self.manifest_manager.current_timestamp()
            )
            record["silver_s3_error"] = str(error)

            self.save_batch_record(record)

            self.manifest_manager.update_batch_status(
                run_batch_id,
                "FAILED",
                error=error
            )

            raise

    def run(self):

        results = {
            "SUCCESS": 0,
            "SKIPPED": 0,
            "FAILED": 0
        }

        for batch_name in BATCHES:

            try:

                status = self.process_batch(batch_name)
                results[status] += 1

            except Exception as error:

                results["FAILED"] += 1

                print(
                    f"\nUPLOAD STOPPED at {batch_name}: {error}"
                )

                break

        print("\n" + "=" * 65)
        print("INCREMENTAL SILVER S3 SUMMARY")
        print("=" * 65)

        print("Successful:", results["SUCCESS"])
        print("Skipped:", results["SKIPPED"])
        print("Failed:", results["FAILED"])

        return results


if __name__ == "__main__":

    uploader = IncrementalSilverS3Uploader()
    uploader.run()
