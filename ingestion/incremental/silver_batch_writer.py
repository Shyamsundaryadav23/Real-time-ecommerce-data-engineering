
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[2]

INCREMENTAL_SILVER_DIR = (
    PROJECT_ROOT / "data" / "silver" / "incremental"
)


class IncrementalSilverWriter:

    def __init__(self, batch_name):

        if not batch_name.startswith("batch_"):
            raise ValueError("Invalid batch name")

        self.batch_name = batch_name

        self.final_path = (
            INCREMENTAL_SILVER_DIR / batch_name
        )

        self.staging_path = (
            INCREMENTAL_SILVER_DIR
            / "_staging"
            / batch_name
        )

        if self.final_path.exists():
            raise FileExistsError(
                f"Final Silver batch already exists: {self.final_path}"
            )

        if self.staging_path.exists():
            raise FileExistsError(
                f"Staging directory already exists: {self.staging_path}. "
                "Inspect it before retrying."
            )

        self.staging_path.mkdir(
            parents=True,
            exist_ok=False
        )

    def write_dataset(self, df, dataset_name):

        if not dataset_name.replace("_", "").isalnum():
            raise ValueError("Invalid dataset name")

        output_path = self.staging_path / dataset_name

        df.write \
            .mode("errorifexists") \
            .option("compression", "snappy") \
            .parquet(str(output_path))

        return {
            "dataset": dataset_name,
            "format": "parquet",
            "compression": "snappy",
            "path": str(output_path),
            "status": "success"
        }

    def publish_batch(self):

        if self.final_path.exists():
            raise FileExistsError(
                "Final batch directory already exists"
            )

        if not self.staging_path.exists():
            raise FileNotFoundError(
                "Staging directory does not exist"
            )

        expected = {
            "orders",
            "order_items",
            "payments",
            "reviews"
        }

        actual = {
            path.name
            for path in self.staging_path.iterdir()
            if path.is_dir()
        }

        if actual != expected:
            raise ValueError(
                f"Incomplete batch. Expected {expected}, got {actual}"
            )

        self.final_path.parent.mkdir(
            parents=True,
            exist_ok=True
        )

        self.staging_path.rename(self.final_path)

        return self.final_path
