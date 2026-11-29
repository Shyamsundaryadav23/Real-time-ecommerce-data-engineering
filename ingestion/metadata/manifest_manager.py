
import hashlib
import json
import uuid

from pathlib import Path
from datetime import datetime, timezone


class ManifestManager:
    """Manage ingestion metadata and incremental processing state."""

    def __init__(self, manifest_path):
        self.manifest_path = Path(manifest_path)
        self.manifest_path.parent.mkdir(
            parents=True,
            exist_ok=True
        )

    @staticmethod
    def current_timestamp():
        return datetime.now(timezone.utc).isoformat()

    @staticmethod
    def generate_batch_id():
        return str(uuid.uuid4())

    @staticmethod
    def calculate_checksum(file_path):
        """Calculate SHA-256 checksum without loading the entire file."""

        sha256 = hashlib.sha256()

        with open(file_path, "rb") as file:
            for chunk in iter(lambda: file.read(1024 * 1024), b""):
                sha256.update(chunk)

        return sha256.hexdigest()

    def load_manifest(self):
        if not self.manifest_path.exists():
            return {
                "project": "Real-Time E-Commerce Data Engineering",
                "records": [],
                "batches": [],
                "watermarks": {}
            }

        with open(self.manifest_path, "r", encoding="utf-8") as file:
            manifest = json.load(file)

        # Backward compatibility with the existing manifest.
        manifest.setdefault("records", [])
        manifest.setdefault("batches", [])
        manifest.setdefault("watermarks", {})

        return manifest

    def save_manifest(self, manifest):
        """Persist manifest metadata."""

        with open(self.manifest_path, "w", encoding="utf-8") as file:
            json.dump(manifest, file, indent=4)

    def record_upload(self, result, dataset, layer="bronze",
                      batch_id=None, checksum=None):

        manifest = self.load_manifest()

        record = {
            "dataset": dataset,
            "file": result["file"],
            "s3_key": result["s3_key"],
            "size_bytes": result["size_bytes"],
            "layer": layer,
            "status": result["status"],
            "uploaded_at": self.current_timestamp(),
            "batch_id": batch_id,
            "checksum": checksum
        }

        manifest["records"].append(record)
        self.save_manifest(manifest)

        return record

    def record_skip(self, dataset, file, s3_key, checksum, batch_id,
                layer="bronze"):

        """Record a file skipped because its checksum is unchanged."""

        manifest = self.load_manifest()

        record = {
            "dataset": dataset,
            "file": file,
            "s3_key": s3_key,
            "layer": layer,
            "status": "SKIPPED",
            "reason": "Checksum unchanged",
            "checksum": checksum,
            "batch_id": batch_id,
            "skipped_at": self.current_timestamp()
        }

        manifest["records"].append(record)
        self.save_manifest(manifest)

        return record

    def start_batch(self):
        """Create a new pipeline batch."""

        batch_id = self.generate_batch_id()

        batch = {
            "batch_id": batch_id,
            "status": "RUNNING",
            "started_at": self.current_timestamp(),
            "completed_at": None,
            "error": None
        }

        manifest = self.load_manifest()
        manifest["batches"].append(batch)
        self.save_manifest(manifest)

        return batch_id

    def update_batch_status(self, batch_id, status, error=None):
        """Update the status of an existing batch."""

        manifest = self.load_manifest()

        for batch in reversed(manifest["batches"]):
            if batch["batch_id"] == batch_id:
                batch["status"] = status
                batch["error"] = str(error) if error else None

                if status in ("SUCCESS", "FAILED"):
                    batch["completed_at"] = self.current_timestamp()

                self.save_manifest(manifest)
                return batch

        raise ValueError(f"Unknown batch ID: {batch_id}")

    def set_watermark(self, dataset, value):
        """Save the last successfully processed source position."""

        manifest = self.load_manifest()

        manifest["watermarks"][dataset] = {
            "value": value,
            "updated_at": self.current_timestamp()
        }

        self.save_manifest(manifest)

    def get_watermark(self, dataset):
        """Retrieve the saved source watermark."""

        manifest = self.load_manifest()

        watermark = manifest["watermarks"].get(dataset)

        return watermark["value"] if watermark else None

    def get_latest_successful_checksum(self, dataset, layer="bronze"):
        """Return the checksum from the latest successful upload."""

        manifest = self.load_manifest()

        records = [
            record for record in manifest["records"]
            if record["dataset"] == dataset
            and record["layer"] == layer
            and record["status"] == "SUCCESS"
            and record.get("checksum")
        ]

        if not records:
            return None

        latest_record = max(
            records,
            key=lambda record: record["uploaded_at"]
        )

        return latest_record["checksum"]
