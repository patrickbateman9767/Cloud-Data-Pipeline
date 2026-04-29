"""
etl_pipeline.py
---------------
AWS Glue ETL Job: Cloud-Based Data Processing Pipeline
Author: [Your Name]
Course: Cloud Computing — Spring 2025

What this script does:
  1. Reads raw sales CSV files from an S3 bucket
  2. Cleans and transforms the data (removes nulls, standardises columns, etc.)
  3. Aggregates total revenue by product category
  4. Writes the cleaned + aggregated results back to a separate S3 bucket

NOTE: This runs inside AWS Glue, which provides the 'glueContext' and 'spark'
objects automatically. When testing locally, use the local fallback at the bottom.
"""

import sys
import logging
from datetime import datetime

# ── AWS Glue imports (available inside Glue runtime) ──────────────────────────
try:
    from awsglue.transforms import *
    from awsglue.utils import getResolvedOptions
    from pyspark.context import SparkContext
    from awsglue.context import GlueContext
    from awsglue.job import Job
    import pyspark.sql.functions as F
    from pyspark.sql.types import DoubleType, IntegerType
    GLUE_MODE = True
except ImportError:
    # Running locally — fall back to plain pandas
    import pandas as pd
    GLUE_MODE = False

# ── Configuration ─────────────────────────────────────────────────────────────
# ⚠️  Update these to match your actual S3 bucket names before running.
RAW_BUCKET      = "your-name-pipeline-raw"
PROCESSED_BUCKET = "your-name-pipeline-processed"

RAW_PREFIX      = "raw/sales/"          # where input CSVs live inside the bucket
OUTPUT_PREFIX   = "processed/sales/"   # where results will be written

# ── Logging setup ─────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)s  %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)


# ══════════════════════════════════════════════════════════════════════════════
#  TRANSFORMATION FUNCTIONS
#  These are pure Python / Pandas-style logic so they're easy to unit-test.
# ══════════════════════════════════════════════════════════════════════════════

def clean_column_names(df):
    """
    Lowercase all column names and replace spaces with underscores.
    Avoids weird column-name bugs down the line.

    Example:  'Sale Amount' → 'sale_amount'
    """
    if GLUE_MODE:
        new_cols = [c.lower().replace(" ", "_") for c in df.columns]
        for old, new in zip(df.columns, new_cols):
            if old != new:
                df = df.withColumnRenamed(old, new)
        return df
    else:
        df.columns = [c.lower().replace(" ", "_") for c in df.columns]
        return df


def remove_null_rows(df, critical_columns):
    """
    Drop rows where any of the critical_columns are null/empty.
    We don't want incomplete records polluting our aggregations.
    """
    log.info(f"Removing nulls from columns: {critical_columns}")
    if GLUE_MODE:
        return df.dropna(subset=critical_columns)
    else:
        return df.dropna(subset=critical_columns)


def cast_numeric_columns(df):
    """
    Ensure revenue and quantity columns are proper numbers,
    not strings (which is common when reading raw CSVs).
    """
    if GLUE_MODE:
        df = df.withColumn("sale_amount", df["sale_amount"].cast(DoubleType()))
        df = df.withColumn("quantity",    df["quantity"].cast(IntegerType()))
    else:
        df["sale_amount"] = pd.to_numeric(df["sale_amount"], errors="coerce")
        df["quantity"]    = pd.to_numeric(df["quantity"],    errors="coerce")
    return df


def filter_valid_dates(df, date_column="sale_date"):
    """
    Keep only rows where the sale date is not in the future.
    This catches data-entry errors where someone typed 2099 instead of 2024.
    """
    today = datetime.today().strftime("%Y-%m-%d")
    log.info(f"Filtering dates <= {today}")
    if GLUE_MODE:
        return df.filter(F.col(date_column) <= today)
    else:
        df[date_column] = pd.to_datetime(df[date_column], errors="coerce")
        return df[df[date_column] <= today].copy()


def add_metadata_columns(df):
    """
    Add pipeline metadata so we know when and where this data was processed.
    Helpful when debugging months-old output files.
    """
    run_ts = datetime.utcnow().isoformat()
    if GLUE_MODE:
        df = df.withColumn("pipeline_run_ts", F.lit(run_ts))
        df = df.withColumn("pipeline_version", F.lit("1.0"))
    else:
        df["pipeline_run_ts"]  = run_ts
        df["pipeline_version"] = "1.0"
    return df


def aggregate_by_category(df):
    """
    Summarise total revenue, total units sold, and number of transactions
    per product category.

    Output schema:
        category | total_revenue | total_units | transaction_count
    """
    log.info("Aggregating data by product category...")
    if GLUE_MODE:
        return (
            df.groupBy("category")
              .agg(
                  F.round(F.sum("sale_amount"), 2).alias("total_revenue"),
                  F.sum("quantity").alias("total_units"),
                  F.count("*").alias("transaction_count"),
              )
              .orderBy(F.desc("total_revenue"))
        )
    else:
        agg = (
            df.groupby("category")
              .agg(
                  total_revenue=("sale_amount", "sum"),
                  total_units=("quantity", "sum"),
                  transaction_count=("sale_amount", "count"),
              )
              .reset_index()
        )
        agg["total_revenue"] = agg["total_revenue"].round(2)
        return agg.sort_values("total_revenue", ascending=False)


# ══════════════════════════════════════════════════════════════════════════════
#  MAIN PIPELINE  (Glue mode)
# ══════════════════════════════════════════════════════════════════════════════

def run_glue_pipeline():
    """Entry point when running inside AWS Glue."""
    args = getResolvedOptions(sys.argv, ["JOB_NAME"])

    sc          = SparkContext()
    glueContext = GlueContext(sc)
    spark       = glueContext.spark_session
    job         = Job(glueContext)
    job.init(args["JOB_NAME"], args)

    raw_path    = f"s3://{RAW_BUCKET}/{RAW_PREFIX}"
    output_path = f"s3://{PROCESSED_BUCKET}/{OUTPUT_PREFIX}"

    log.info(f"Reading raw data from: {raw_path}")

    # ── 1. EXTRACT ─────────────────────────────────────────────────────────
    df = spark.read.option("header", "true").csv(raw_path)
    log.info(f"Loaded {df.count()} rows, {len(df.columns)} columns")

    # ── 2. TRANSFORM ────────────────────────────────────────────────────────
    df = clean_column_names(df)
    df = cast_numeric_columns(df)
    df = remove_null_rows(df, critical_columns=["category", "sale_amount", "sale_date"])
    df = filter_valid_dates(df)
    df = add_metadata_columns(df)
    log.info(f"After cleaning: {df.count()} rows remaining")

    # Aggregate for summary output
    agg_df = aggregate_by_category(df)

    # ── 3. LOAD ─────────────────────────────────────────────────────────────
    log.info(f"Writing cleaned records to: {output_path}cleaned/")
    df.write.mode("overwrite").parquet(f"{output_path}cleaned/")

    log.info(f"Writing aggregated summary to: {output_path}summary/")
    agg_df.write.mode("overwrite").parquet(f"{output_path}summary/")

    job.commit()
    log.info("✅ Glue job completed successfully.")


# ══════════════════════════════════════════════════════════════════════════════
#  LOCAL / PANDAS FALLBACK  (for development & testing without AWS)
# ══════════════════════════════════════════════════════════════════════════════

def run_local_pipeline(input_path="data/raw/sample_sales.csv",
                       output_dir="data/processed/"):
    """
    Run the same logic locally using pandas.
    Great for testing transformations without spinning up Glue every time.

    Usage:
        python glue_jobs/etl_pipeline.py
    """
    import os
    import pandas as pd

    log.info(f"[LOCAL MODE] Reading: {input_path}")
    df = pd.read_csv(input_path)
    log.info(f"Loaded {len(df)} rows")

    # Apply the same transformation steps
    df = clean_column_names(df)
    df = cast_numeric_columns(df)
    df = remove_null_rows(df, critical_columns=["category", "sale_amount", "sale_date"])
    df = filter_valid_dates(df)
    df = add_metadata_columns(df)
    log.info(f"After cleaning: {len(df)} rows remaining")

    agg_df = aggregate_by_category(df)

    # Write results locally
    os.makedirs(output_dir, exist_ok=True)
    cleaned_path = f"{output_dir}cleaned_sales.csv"
    summary_path = f"{output_dir}category_summary.csv"

    df.to_csv(cleaned_path, index=False)
    agg_df.to_csv(summary_path, index=False)

    log.info(f"✅ Cleaned data saved to:  {cleaned_path}")
    log.info(f"✅ Summary saved to:       {summary_path}")

    print("\n── Category Summary ──")
    print(agg_df.to_string(index=False))


# ══════════════════════════════════════════════════════════════════════════════
#  ENTRYPOINT
# ══════════════════════════════════════════════════════════════════════════════

if __name__ == "__main__":
    if GLUE_MODE:
        run_glue_pipeline()
    else:
        run_local_pipeline()
