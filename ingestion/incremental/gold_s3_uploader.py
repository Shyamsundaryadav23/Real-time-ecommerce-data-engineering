
from pathlib import Path

from ingestion.aws.s3_uploader import S3Uploader
from ingestion.metadata.manifest_manager import ManifestManager


PROJECT_ROOT = Path(__file__).resolve().parents[2]

LOCAL_GOLD_DIR = PROJECT_ROOT / "data" / "gold" / "incremental"

MANIFEST_PATH = (
    PROJECT_ROOT
    / "ingestion"
    / "metadata"
    / "ingestion_manifest.json"
)

BUCKET_NAME = "olist-ecommerce-data-lake-2026"
REGION_NAME = "ap-south-1"

TABLES = [
    "fact_orders",
    "fact_order_items",
    "fact_payments"
]

BATCHES = [
    "batch_01",
    "batch_02",
    "batch_03",
    "batch_04"
]

S3_PREFIX = "gold/incremental"


class IncrementalGoldS3Uploader:

    def __init__(self):

        self.uploader = S3Uploader(
            bucket_name=BUCKET_NAME,
            region_name=REGION_NAME,
            profile_name="olist-project"
        )

        self.manifest_manager = ManifestManager(MANIFEST_PATH)

    def get_batch_record(self, batch_name):

        manifest = self.manifest_manager.load_manifest()

        for record in manifest.get("incremental_batches", []):

            if record["source_batch"] == batch_name:
                return record

        raise ValueError(f"Batch not found: {batch_name}")

    def save_batch_record(self, record):

        manifest = self.manifest_manager.load_manifest()

        records = manifest.setdefault("incremental_batches", [])

        for index, existing in enumerate(records):

            if existing["source_batch"] == record["source_batch"]:
                records[index] = record
                break

        else:
            raise ValueError(
                f"Cannot update unknown batch: {record['source_batch']}"
            )

        self.manifest_manager.save_manifest(manifest)

    def get_batch_files(self, batch_name):

        batch_dir = LOCAL_GOLD_DIR / batch_name

        if not batch_dir.is_dir():
            raise FileNotFoundError(
                f"Gold batch directory missing: {batch_dir}"
            )

        files = {}

        for table in TABLES:

            table_dir = batch_dir / table

            if not table_dir.is_dir():
                raise FileNotFoundError(
                    f"Missing Gold table: {table_dir}"
                )

            parquet_files = sorted(table_dir.rglob("*.parquet"))

            if not parquet_files:
                raise FileNotFoundError(
                    f"No Parquet files found: {table_dir}"
                )

            files[table] = parquet_files

        return files

    def get_batch_checksums(self, files, batch_name):

        checksums = {}

        for table, parquet_files in files.items():

            for file_path in parquet_files:

                relative_path = file_path.relative_to(
                    LOCAL_GOLD_DIR / batch_name / table
                ).as_posix()

                checksum_key = f"{table}/{relative_path}"

                checksums[checksum_key] = (
                    self.manifest_manager.calculate_checksum(file_path)
                )

        return checksums

    def process_batch(self, batch_name):

        print("\n" + "=" * 65)
        print("INCREMENTAL GOLD S3 UPLOAD:", batch_name)
        print("=" * 65)

        record = self.get_batch_record(batch_name)

        if record.get("status") != "SUCCESS":
            raise ValueError(
                f"{batch_name} Bronze status is not SUCCESS."
            )

        if record.get("silver_status") != "SUCCESS":
            raise ValueError(
                f"{batch_name} Silver status is not SUCCESS."
            )

        if not (LOCAL_GOLD_DIR / batch_name).is_dir():
            raise FileNotFoundError(
                f"Incremental Gold not published locally: {batch_name}"
            )

        files = self.get_batch_files(batch_name)

        checksums = self.get_batch_checksums(files, batch_name)

        previous_status = record.get("gold_s3_status")
        previous_checksums = record.get("gold_s3_checksums")

        if previous_status == "SUCCESS":

            if previous_checksums != checksums:
                raise ValueError(
                    f"{batch_name} Gold files changed after successful upload."
                )

            print("SKIPPED: Already uploaded; checksums match.")
            return "SKIPPED"

        if previous_checksums and previous_checksums != checksums:
            raise ValueError(
                f"{batch_name} Gold files changed since previous upload attempt."
            )

        run_batch_id = self.manifest_manager.start_batch()

        record["gold_s3_status"] = "RUNNING"
        record["gold_s3_checksums"] = checksums
        record["gold_s3_run_batch_id"] = run_batch_id
        record["gold_s3_started_at"] = (
            self.manifest_manager.current_timestamp()
        )
        record["gold_s3_completed_at"] = None
        record["gold_s3_error"] = None

        self.save_batch_record(record)

        uploaded_file_records = []

        try:

            for table, parquet_files in files.items():

                for local_path in parquet_files:

                    relative_path = local_path.relative_to(
                        LOCAL_GOLD_DIR / batch_name
                    ).as_posix()

                    s3_key = (
                        f"{S3_PREFIX}/{batch_name}/{relative_path}"
                    )

                    checksum_key = (
                        f"{table}/"
                        + local_path.relative_to(
                            LOCAL_GOLD_DIR / batch_name / table
                        ).as_posix()
                    )

                    checksum = checksums[checksum_key]

                    print(
                        f"Uploading {batch_name} | "
                        f"{table} | {local_path.name}"
                    )

                    result = self.uploader.upload_file(
                        local_path,
                        s3_key
                    )

                    self.manifest_manager.record_upload(
                        result=result,
                        dataset=f"{table}_{batch_name}",
                        layer="gold_incremental",
                        batch_id=run_batch_id,
                        checksum=checksum
                    )

                    uploaded_file_records.append({
                        "table": table,
                        "s3_key": s3_key,
                        "size_bytes": result["size_bytes"],
                        "checksum": checksum
                    })

            record["gold_s3_status"] = "SUCCESS"
            record["gold_s3_files"] = uploaded_file_records
            record["gold_s3_completed_at"] = (
                self.manifest_manager.current_timestamp()
            )
            record["gold_s3_error"] = None

            self.save_batch_record(record)

            self.manifest_manager.update_batch_status(
                run_batch_id,
                "SUCCESS"
            )

            print("\nGOLD BATCH UPLOAD SUCCESS")
            print("Verified files:", len(uploaded_file_records))

            return "SUCCESS"

        except Exception as error:

            record["gold_s3_status"] = "FAILED"
            record["gold_s3_files"] = uploaded_file_records
            record["gold_s3_completed_at"] = (
                self.manifest_manager.current_timestamp()
            )
            record["gold_s3_error"] = str(error)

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
        print("INCREMENTAL GOLD S3 SUMMARY")
        print("=" * 65)

        print("Successful:", results["SUCCESS"])
        print("Skipped:", results["SKIPPED"])
        print("Failed:", results["FAILED"])

        return results


if __name__ == "__main__":

    uploader = IncrementalGoldS3Uploader()
    uploader.run()
