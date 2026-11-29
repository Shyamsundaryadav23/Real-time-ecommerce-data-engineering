
from pathlib import Path

from ingestion.metadata.manifest_manager import ManifestManager


PROJECT_ROOT = Path(__file__).resolve().parents[2]

MANIFEST_PATH = (
    PROJECT_ROOT
    / "ingestion"
    / "metadata"
    / "ingestion_manifest.json"
)


class SilverBatchTracker:

    def __init__(self):

        self.manager = ManifestManager(
            MANIFEST_PATH
        )

    def get_batch(self, batch_name):

        manifest = self.manager.load_manifest()

        for record in manifest.get(
            "incremental_batches", []
        ):

            if record["source_batch"] == batch_name:
                return record

        raise ValueError(
            f"Bronze batch not found: {batch_name}"
        )

    def update_status(
        self,
        batch_name,
        status,
        error=None,
        rows=None
    ):

        allowed_statuses = [
            "RUNNING",
            "SUCCESS",
            "FAILED"
        ]

        if status not in allowed_statuses:
            raise ValueError(
                f"Invalid Silver status: {status}"
            )

        manifest = self.manager.load_manifest()

        for record in manifest.get(
            "incremental_batches", []
        ):

            if record["source_batch"] != batch_name:
                continue

            if record["status"] != "SUCCESS":
                raise ValueError(
                    f"Bronze batch is not successful: {batch_name}"
                )

            record["silver_status"] = status

            if status == "RUNNING":

                record["silver_started_at"] = (
                    self.manager.current_timestamp()
                )

                record["silver_completed_at"] = None
                record["silver_error"] = None
                record["silver_rows"] = {}

            elif status == "SUCCESS":

                record["silver_completed_at"] = (
                    self.manager.current_timestamp()
                )

                record["silver_error"] = None
                record["silver_rows"] = rows or {}

            elif status == "FAILED":

                record["silver_completed_at"] = (
                    self.manager.current_timestamp()
                )

                record["silver_error"] = str(error)

            self.manager.save_manifest(manifest)

            return record

        raise ValueError(
            f"Unknown incremental batch: {batch_name}"
        )
