
from pathlib import Path

from pyspark.sql import DataFrame

from config.schemas.gold_schemas import GOLD_SCHEMAS


PROJECT_ROOT = Path(__file__).resolve().parents[2]

INCREMENTAL_GOLD_DIR = (
    PROJECT_ROOT / "data" / "gold" / "incremental"
)

EXPECTED_TABLES = {
    "fact_orders",
    "fact_order_items",
    "fact_payments",
}


class IncrementalGoldWriter:
    """Safely stage and publish batch-specific Gold fact tables."""

    def __init__(self, batch_name: str):
        if not batch_name.startswith("batch_"):
            raise ValueError(f"Invalid batch name: {batch_name}")

        self.batch_name = batch_name

        self.final_path = INCREMENTAL_GOLD_DIR / batch_name

        self.staging_path = (
            INCREMENTAL_GOLD_DIR / "_staging" / batch_name
        )

        if self.final_path.exists():
            raise FileExistsError(
                f"Gold batch already published: {self.final_path}"
            )

        if self.staging_path.exists():
            raise FileExistsError(
                f"Gold staging directory already exists: "
                f"{self.staging_path}. Inspect it before retrying."
            )

        self.staging_path.mkdir(
            parents=True,
            exist_ok=False,
        )

    def write_dataset(
        self,
        df: DataFrame,
        table_name: str,
    ) -> dict:

        if table_name not in EXPECTED_TABLES:
            raise ValueError(
                f"Unexpected incremental Gold table: {table_name}"
            )

        expected_columns = [
            field.name
            for field in GOLD_SCHEMAS[table_name].fields
        ]

        if df.columns != expected_columns:
            raise ValueError(
                f"Schema mismatch for {table_name}. "
                f"Expected: {expected_columns}; "
                f"Actual: {df.columns}"
            )

        output_path = self.staging_path / table_name

        if output_path.exists():
            raise FileExistsError(
                f"Dataset already exists in staging: {output_path}"
            )

        row_count = df.count()

        (
            df.write
            .mode("errorifexists")
            .option("compression", "snappy")
            .parquet(str(output_path))
        )

        print(
            f"GOLD STAGED | {table_name} | "
            f"Rows: {row_count} | Path: {output_path}"
        )

        return {
            "table": table_name,
            "rows": row_count,
            "path": str(output_path),
            "status": "SUCCESS",
        }

    def publish_batch(self) -> Path:

        if self.final_path.exists():
            raise FileExistsError(
                f"Gold batch already exists: {self.final_path}"
            )

        if not self.staging_path.exists():
            raise FileNotFoundError(
                f"Gold staging directory missing: {self.staging_path}"
            )

        actual_tables = {
            path.name
            for path in self.staging_path.iterdir()
            if path.is_dir()
        }

        if actual_tables != EXPECTED_TABLES:
            raise ValueError(
                f"Incomplete Gold batch. "
                f"Expected {EXPECTED_TABLES}; "
                f"Found {actual_tables}"
            )

        self.final_path.parent.mkdir(
            parents=True,
            exist_ok=True,
        )

        self.staging_path.rename(self.final_path)

        print(
            f"\nGOLD BATCH PUBLISHED: {self.final_path}"
        )

        return self.final_path
