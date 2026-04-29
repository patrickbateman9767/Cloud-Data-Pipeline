"""
upload_to_s3.py
---------------
Uploads local CSV files from data/raw/ to the S3 raw bucket.

Usage:
    python scripts/upload_to_s3.py
    python scripts/upload_to_s3.py --file data/raw/my_file.csv
"""

import os
import sys
import argparse
import logging
import boto3
from botocore.exceptions import NoCredentialsError, ClientError

logging.basicConfig(level=logging.INFO, format="%(levelname)s  %(message)s")
log = logging.getLogger(__name__)

# ── Configuration — update to match your bucket names ─────────────────────────
RAW_BUCKET = "your-name-pipeline-raw"
S3_PREFIX  = "raw/sales/"
LOCAL_DIR  = "data/raw/"


def upload_file(local_path: str, bucket: str, s3_key: str) -> bool:
    """Upload a single file to S3. Returns True on success."""
    s3 = boto3.client("s3")
    try:
        s3.upload_file(local_path, bucket, s3_key)
        log.info(f"✅  Uploaded: {local_path}  →  s3://{bucket}/{s3_key}")
        return True
    except FileNotFoundError:
        log.error(f"Local file not found: {local_path}")
    except NoCredentialsError:
        log.error("AWS credentials not found. Run: aws configure")
    except ClientError as e:
        log.error(f"AWS error: {e}")
    return False


def upload_directory(local_dir: str, bucket: str, prefix: str):
    """Upload all CSV files in a local directory to S3."""
    files = [f for f in os.listdir(local_dir) if f.endswith(".csv")]
    if not files:
        log.warning(f"No CSV files found in {local_dir}")
        return

    log.info(f"Found {len(files)} CSV file(s) to upload...")
    success_count = 0
    for filename in files:
        local_path = os.path.join(local_dir, filename)
        s3_key     = f"{prefix}{filename}"
        if upload_file(local_path, bucket, s3_key):
            success_count += 1

    log.info(f"Uploaded {success_count}/{len(files)} files successfully.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Upload raw data to S3")
    parser.add_argument("--file", help="Upload a specific file instead of the whole directory")
    parser.add_argument("--bucket", default=RAW_BUCKET, help="Target S3 bucket name")
    args = parser.parse_args()

    if args.file:
        filename = os.path.basename(args.file)
        upload_file(args.file, args.bucket, f"{S3_PREFIX}{filename}")
    else:
        upload_directory(LOCAL_DIR, args.bucket, S3_PREFIX)
