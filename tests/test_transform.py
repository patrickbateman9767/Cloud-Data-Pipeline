"""
test_transform.py
-----------------
Unit tests for the ETL transformation functions.
These run locally with plain pandas — no AWS needed.

Usage:
    pytest tests/test_transform.py -v
"""

import pytest
import pandas as pd
import sys
import os

# Make sure we can import from the glue_jobs folder
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

# Import the functions we want to test
# Since the Glue imports will fail locally, the script falls back to pandas mode
from glue_jobs.etl_pipeline import (
    clean_column_names,
    remove_null_rows,
    cast_numeric_columns,
    filter_valid_dates,
    add_metadata_columns,
    aggregate_by_category,
)


# ── Fixtures ──────────────────────────────────────────────────────────────────

@pytest.fixture
def sample_df():
    """A small, known-good DataFrame for testing."""
    return pd.DataFrame({
        "Sale Date":   ["2024-01-01", "2024-02-15", "2024-03-20"],
        "Category":    ["Electronics", "Clothing", "Books"],
        "Product Name":["Headphones", "Jacket", "Python Book"],
        "Quantity":    ["2", "1", "3"],
        "Sale Amount": ["159.98", "89.99", "49.97"],
    })


@pytest.fixture
def dirty_df():
    """A DataFrame with intentional problems to test cleaning."""
    return pd.DataFrame({
        "category":    ["Electronics", None, "Books", "Clothing"],
        "sale_amount": ["100.00", "50.00", None, "75.00"],
        "quantity":    ["2", "1", "3", "abc"],
        "sale_date":   ["2024-01-01", "2024-02-01", "2024-03-01", "2099-12-01"],
    })


# ── Tests ─────────────────────────────────────────────────────────────────────

class TestCleanColumnNames:
    def test_lowercase_columns(self, sample_df):
        result = clean_column_names(sample_df)
        for col in result.columns:
            assert col == col.lower(), f"Column '{col}' should be lowercase"

    def test_spaces_replaced_with_underscores(self, sample_df):
        result = clean_column_names(sample_df)
        for col in result.columns:
            assert " " not in col, f"Column '{col}' should not have spaces"

    def test_column_count_unchanged(self, sample_df):
        result = clean_column_names(sample_df)
        assert len(result.columns) == len(sample_df.columns)


class TestRemoveNullRows:
    def test_removes_rows_with_null_category(self, dirty_df):
        result = remove_null_rows(dirty_df, critical_columns=["category"])
        assert result["category"].isna().sum() == 0

    def test_removes_rows_with_null_sale_amount(self, dirty_df):
        result = remove_null_rows(dirty_df, critical_columns=["sale_amount"])
        assert result["sale_amount"].isna().sum() == 0

    def test_row_count_decreases(self, dirty_df):
        result = remove_null_rows(dirty_df, critical_columns=["category", "sale_amount"])
        assert len(result) < len(dirty_df)

    def test_clean_data_unchanged(self, sample_df):
        cleaned = clean_column_names(sample_df)
        result = remove_null_rows(cleaned, critical_columns=["category"])
        assert len(result) == len(cleaned)


class TestCastNumericColumns:
    def test_sale_amount_is_float(self, dirty_df):
        result = cast_numeric_columns(dirty_df)
        assert result["sale_amount"].dtype in [float, "float64"]

    def test_invalid_quantity_becomes_nan(self, dirty_df):
        result = cast_numeric_columns(dirty_df)
        # 'abc' should become NaN after casting
        assert result["quantity"].isna().any()


class TestFilterValidDates:
    def test_future_dates_removed(self, dirty_df):
        result = filter_valid_dates(dirty_df, date_column="sale_date")
        # 2099-12-01 should be filtered out
        assert all(result["sale_date"] < pd.Timestamp("2099-01-01"))

    def test_valid_dates_kept(self, dirty_df):
        result = filter_valid_dates(dirty_df, date_column="sale_date")
        assert len(result) >= 1


class TestAddMetadataColumns:
    def test_pipeline_run_ts_added(self, sample_df):
        cleaned = clean_column_names(sample_df)
        result  = add_metadata_columns(cleaned)
        assert "pipeline_run_ts" in result.columns

    def test_pipeline_version_added(self, sample_df):
        cleaned = clean_column_names(sample_df)
        result  = add_metadata_columns(cleaned)
        assert "pipeline_version" in result.columns

    def test_version_value_correct(self, sample_df):
        cleaned = clean_column_names(sample_df)
        result  = add_metadata_columns(cleaned)
        assert result["pipeline_version"].iloc[0] == "1.0"


class TestAggregateByCategory:
    def test_output_has_correct_columns(self, sample_df):
        cleaned = clean_column_names(sample_df)
        cleaned = cast_numeric_columns(cleaned)
        result  = aggregate_by_category(cleaned)
        assert "category"          in result.columns
        assert "total_revenue"     in result.columns
        assert "total_units"       in result.columns
        assert "transaction_count" in result.columns

    def test_one_row_per_category(self, sample_df):
        cleaned = clean_column_names(sample_df)
        cleaned = cast_numeric_columns(cleaned)
        result  = aggregate_by_category(cleaned)
        assert len(result) == sample_df["Category"].nunique()

    def test_revenue_is_positive(self, sample_df):
        cleaned = clean_column_names(sample_df)
        cleaned = cast_numeric_columns(cleaned)
        result  = aggregate_by_category(cleaned)
        assert (result["total_revenue"] > 0).all()
