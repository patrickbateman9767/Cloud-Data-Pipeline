"""
download_results.py
--------------------
Downloads processed output files from the S3 processed bucket to data/processed/.

Usage:
    python scripts/download_results.py
"""

import os
import logging
import boto3
from botocore.exceptions import NoCredentialsError, ClientError

logging.basicConfig(level=logging.INFO, format="%(levelname)s  %(message)s")
log = logging.getLogger(__name__)

PROCESSED_BUCKET = "your-name-pipeline-processed"
S3_PREFIX        = "processed/sales/summary/"   # grab the summary parquet files
LOCAL_OUTPUT_DIR = "data/processed/"


def list_s3_objects(bucket: str, prefix: str):
    """Return a list of all object keys under a given prefix."""
    s3      = boto3.client("s3")
    objects = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            objects.append(obj["Key"])
    return objects


def download_file(bucket: str, s3_key: str, local_path: str):
    """Download a single S3 object to a local path."""
    s3 = boto3.client("s3")
    os.makedirs(os.path.dirname(local_path), exist_ok=True)
    try:
        s3.download_file(bucket, s3_key, local_path)
        log.info(f"✅  Downloaded: s3://{bucket}/{s3_key}  →  {local_path}")
    except NoCredentialsError:
        log.error("AWS credentials not found. Run: aws configure")
    except ClientError as e:
        log.error(f"AWS error: {e}")


if __name__ == "__main__":
    log.info(f"Listing files in s3://{PROCESSED_BUCKET}/{S3_PREFIX}")
    keys = list_s3_objects(PROCESSED_BUCKET, S3_PREFIX)

    if not keys:
        log.warning("No files found. Has the Glue job run yet?")
    else:
        log.info(f"Found {len(keys)} file(s). Downloading...")
        for key in keys:
            # Preserve the S3 folder structure locally
            relative_path = key.replace(S3_PREFIX, "")
            local_path    = os.path.join(LOCAL_OUTPUT_DIR, relative_path)
            download_file(PROCESSED_BUCKET, key, local_path)

        log.info(f"\nAll files saved to: {LOCAL_OUTPUT_DIR}")
