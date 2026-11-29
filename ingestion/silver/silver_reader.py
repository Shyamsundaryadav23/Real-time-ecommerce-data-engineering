
from pathlib import Path
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import StructType

from config.schemas.silver_schemas import SILVER_SCHEMAS


PROJECT_ROOT = Path(__file__).resolve().parents[2]
PROCESSED_DIR = PROJECT_ROOT / "data" / "processed"


class SilverDataReader:

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def get_latest_file(self, dataset: str) -> Path:
        """
        Find the latest validated processed CSV for a dataset.
        """

        if dataset not in SILVER_SCHEMAS:
            raise ValueError(f"Unknown dataset: {dataset}")

        pattern = f"{dataset}_processed_*.csv"
        files = list(PROCESSED_DIR.glob(pattern))

        if not files:
            raise FileNotFoundError(
                f"No processed CSV found for dataset: {dataset}"
            )

        # Timestamp is part of the filename, so lexical sorting works.
        return max(files, key=lambda file: file.name)

    def read_dataset(
        self,
        dataset: str,
        schema: StructType = None
    ) -> DataFrame:
        """
        Read the latest processed CSV using an explicit schema.
        """

        if dataset not in SILVER_SCHEMAS:
            raise ValueError(f"Unknown dataset: {dataset}")

        selected_schema = schema or SILVER_SCHEMAS[dataset]
        file_path = self.get_latest_file(dataset)

        print(f"Reading dataset: {dataset}")
        print(f"Source file: {file_path.name}")

        df = (
            self.spark.read
            .option("header", "true")
            .option("mode", "FAILFAST")
            .option("multiLine", "true")
            .option("quote", '"')
            .option("escape", '"')
            .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
            .option("dateFormat", "yyyy-MM-dd")
            .schema(selected_schema)
            .csv(str(file_path))
        )

        return df

    def get_all_datasets(self) -> dict:
        """
        Read all nine datasets.
        """

        datasets = {}

        for dataset in SILVER_SCHEMAS:
            datasets[dataset] = self.read_dataset(dataset)

        return datasets
