
from pathlib import Path

import boto3
from pyspark.sql import SparkSession, DataFrame

from config.schemas.silver_schemas import SILVER_SCHEMAS


PROJECT_ROOT = Path(__file__).resolve().parents[2]

DOWNLOAD_DIR = (
    PROJECT_ROOT
    / "data"
    / "incremental"
    / "downloaded_batches"
)

BUCKET_NAME = "olist-ecommerce-data-lake-2026"
REGION_NAME = "ap-south-1"

DATASETS = [
    "orders",
    "order_items",
    "payments",
    "reviews"
]


class IncrementalSilverReader:

    def __init__(self, spark: SparkSession):

        self.spark = spark

        self.session = boto3.Session(
            profile_name="olist-project",
            region_name=REGION_NAME
        )

        self.s3 = self.session.client("s3")

        DOWNLOAD_DIR.mkdir(
            parents=True,
            exist_ok=True
        )

    def download_batch(self, batch_name: str) -> dict:
        """
        Download the four CSV files for one batch from S3.
        """

        batch_dir = DOWNLOAD_DIR / batch_name

        batch_dir.mkdir(
            parents=True,
            exist_ok=True
        )

        downloaded_files = {}

        for dataset in DATASETS:

            s3_key = (
                f"bronze/incremental/"
                f"{batch_name}/{dataset}.csv"
            )

            local_path = (
                batch_dir / f"{dataset}.csv"
            )

            print(
                f"Downloading {batch_name}/{dataset}.csv"
            )

            self.s3.download_file(
                BUCKET_NAME,
                s3_key,
                str(local_path)
            )

            downloaded_files[dataset] = local_path

        return downloaded_files

    def read_dataset(
        self,
        dataset: str,
        file_path: Path
    ) -> DataFrame:
        """
        Read a downloaded incremental CSV using
        the existing explicit Silver schema.
        """

        if dataset not in SILVER_SCHEMAS:
            raise ValueError(
                f"Unknown dataset: {dataset}"
            )

        if not file_path.exists():
            raise FileNotFoundError(file_path)

        print(
            f"Reading incremental dataset: {dataset}"
        )

        df = (
            self.spark.read
            .option("header", "true")
            .option("mode", "FAILFAST")
            .option("multiLine", "true")
            .option("quote", '"')
            .option("escape", '"')
            .option(
                "timestampFormat",
                "yyyy-MM-dd HH:mm:ss"
            )
            .option(
                "dateFormat",
                "yyyy-MM-dd"
            )
            .schema(SILVER_SCHEMAS[dataset])
            .csv(str(file_path))
        )

        return df

    def read_batch(self, batch_name: str) -> dict:
        """
        Download and read all four datasets.
        """

        files = self.download_batch(batch_name)

        datasets = {}

        for dataset, file_path in files.items():

            datasets[dataset] = self.read_dataset(
                dataset,
                file_path
            )

        return datasets
