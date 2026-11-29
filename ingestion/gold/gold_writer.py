
from pathlib import Path

from pyspark.sql import DataFrame

from config.schemas.gold_schemas import GOLD_SCHEMAS


PROJECT_ROOT = Path(__file__).resolve().parents[2]
GOLD_DIR = PROJECT_ROOT / "data" / "gold"


class GoldDataWriter:
    """Write validated Gold tables as compressed Parquet datasets."""

    def __init__(self, output_dir: Path = GOLD_DIR):
        self.output_dir = Path(output_dir)

    def write_dataset(self, df: DataFrame, table_name: str) -> Path:
        if table_name not in GOLD_SCHEMAS:
            raise ValueError(f"Unknown Gold table: {table_name}")

        expected_schema = GOLD_SCHEMAS[table_name]

        actual_columns = df.columns
        expected_columns = [field.name for field in expected_schema.fields]

        if actual_columns != expected_columns:
            raise ValueError(
                f"Schema mismatch for {table_name}.\n"
                f"Expected: {expected_columns}\n"
                f"Actual: {actual_columns}"
            )

        output_path = self.output_dir / table_name

        (
            df.write
            .mode("overwrite")
            .option("compression", "snappy")
            .parquet(str(output_path))
        )

        print(
            f"SUCCESS | {table_name} | "
            f"Rows: {df.count()} | Path: {output_path}"
        )

        return output_path
