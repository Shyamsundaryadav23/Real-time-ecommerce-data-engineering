
import logging
from pathlib import Path

import boto3
from botocore.exceptions import ClientError, BotoCoreError


class S3Uploader:
    """Reusable uploader for Amazon S3."""

    def __init__(
        self,
        bucket_name,
        region_name="ap-south-1",
        profile_name="olist-project"
    ):
        self.bucket_name = bucket_name
        self.region_name = region_name

        session = boto3.Session(
            profile_name=profile_name,
            region_name=region_name
        )

        self.s3_client = session.client("s3")

        self.logger = logging.getLogger(__name__)

    def upload_file(self, local_file_path, s3_key):
        """Upload one local file to an S3 object key."""

        local_file_path = Path(local_file_path)

        if not local_file_path.exists():
            raise FileNotFoundError(
                f"File not found: {local_file_path}"
            )

        if not local_file_path.is_file():
            raise ValueError(
                f"Path is not a file: {local_file_path}"
            )

        try:
            self.logger.info(
                "Uploading %s to s3://%s/%s",
                local_file_path,
                self.bucket_name,
                s3_key
            )

            self.s3_client.upload_file(
                str(local_file_path),
                self.bucket_name,
                s3_key
            )

            response = self.s3_client.head_object(
                Bucket=self.bucket_name,
                Key=s3_key
            )

            uploaded_size = response["ContentLength"]
            local_size = local_file_path.stat().st_size

            if uploaded_size != local_size:
                raise RuntimeError(
                    f"Size mismatch for {local_file_path.name}"
                )

            self.logger.info(
                "Upload verified: %s (%s bytes)",
                s3_key,
                uploaded_size
            )

            return {
                "file": local_file_path.name,
                "s3_key": s3_key,
                "size_bytes": uploaded_size,
                "status": "SUCCESS"
            }

        except (ClientError, BotoCoreError) as error:
            self.logger.exception(
                "S3 upload failed for %s",
                local_file_path.name
            )
            raise RuntimeError(
                f"Unable to upload {local_file_path.name}"
            ) from error
