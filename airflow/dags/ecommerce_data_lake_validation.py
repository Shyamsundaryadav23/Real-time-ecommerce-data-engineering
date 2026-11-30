from datetime import datetime

import boto3
import pendulum

from airflow.sdk import dag, task


BUCKET = "olist-ecommerce-data-lake-2026"
REGION = "ap-south-1"


@dag(
    dag_id="ecommerce_data_lake_validation",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 11, 30, tz="UTC"),
    catchup=False,
    tags=["ecommerce", "aws", "s3", "data-engineering"],
)
def ecommerce_data_lake_validation():

    @task
    def validate_s3_layer(layer: str, prefix: str):
        s3 = boto3.client("s3", region_name=REGION)
        paginator = s3.get_paginator("list_objects_v2")

        object_count = 0
        total_bytes = 0

        for page in paginator.paginate(Bucket=BUCKET, Prefix=prefix):
            for obj in page.get("Contents", []):
                object_count += 1
                total_bytes += obj["Size"]

        if object_count == 0:
            raise ValueError(f"No S3 objects found in {layer}: {prefix}")

        result = {
            "layer": layer,
            "objects": object_count,
            "size_mb": round(total_bytes / (1024 * 1024), 2),
        }

        print(f"VALIDATION SUCCESS: {result}")
        return result

    @task
    def validation_summary(bronze, silver, gold):
        results = [bronze, silver, gold]

        print("ECOMMERCE DATA LAKE VALIDATION SUMMARY")
        for result in results:
            print(
                f"{result['layer']} | "
                f"Objects: {result['objects']} | "
                f"Size: {result['size_mb']} MB"
            )

        print("All three S3 layers passed validation.")

    bronze = validate_s3_layer("Bronze", "bronze/incremental/")
    silver = validate_s3_layer("Silver", "silver/incremental/")
    gold = validate_s3_layer("Gold", "gold/incremental/")

    validation_summary(bronze, silver, gold)


ecommerce_data_lake_validation()
