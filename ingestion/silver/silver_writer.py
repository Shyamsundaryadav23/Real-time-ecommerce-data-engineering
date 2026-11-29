
from pathlib import Path
from pyspark.sql import DataFrame


PROJECT_ROOT = Path(__file__).resolve().parents[2]
SILVER_DIR = PROJECT_ROOT / "data" / "silver"


class SilverDataWriter:

    def __init__(self):
        SILVER_DIR.mkdir(parents=True, exist_ok=True)

    
    def write_dataset(
        self,
        df: DataFrame,
        dataset_name: str,
        partition_columns: list = None
    ) -> dict:
        if not dataset_name.replace("_", "").isalnum():
            raise ValueError(f"Invalid dataset name: {dataset_name}")

        output_path = SILVER_DIR / dataset_name

        if partition_columns:
            missing = [
                col for col in partition_columns
                if col not in df.columns
            ]
            if missing:
                raise ValueError(f"Partition columns missing: {missing}")

            # Keep all records belonging to the same partition key
            # together in one Spark execution partition.
            df = df.repartition(32, *partition_columns)

        writer = (
            df.write
            .mode("overwrite")
            .option("compression", "snappy")
        )

        if partition_columns:
            writer = writer.partitionBy(*partition_columns)

        writer.parquet(str(output_path))

        return {
            "dataset": dataset_name,
            "format": "parquet",
            "path": str(output_path),
            "status": "success"
        }
