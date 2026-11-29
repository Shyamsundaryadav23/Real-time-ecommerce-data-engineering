
import json
from pathlib import Path
from datetime import datetime, timezone


class ManifestManager:
    """Manage ingestion metadata for uploaded datasets."""

    def __init__(self, manifest_path):
        self.manifest_path = Path(manifest_path)
        self.manifest_path.parent.mkdir(
            parents=True,
            exist_ok=True
        )

    def load_manifest(self):
        if not self.manifest_path.exists():
            return {
                "project": "Real-Time E-Commerce Data Engineering",
                "records": []
            }

        with open(self.manifest_path, "r", encoding="utf-8") as file:
            return json.load(file)

    def record_upload(self, result, dataset, layer="bronze"):
        manifest = self.load_manifest()

        record = {
            "dataset": dataset,
            "file": result["file"],
            "s3_key": result["s3_key"],
            "size_bytes": result["size_bytes"],
            "layer": layer,
            "status": result["status"],
            "uploaded_at": datetime.now(timezone.utc).isoformat()
        }

        manifest["records"].append(record)

        with open(self.manifest_path, "w", encoding="utf-8") as file:
            json.dump(manifest, file, indent=4)

        return record
