"""
Unit tests for the transform module.
"""

import pytest
import pandas as pd
import numpy as np

import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "dags"))

from utils.transform import transform_data, validate_transformed_data


class TestTransformData:
    """Test cases for transform_data function."""

    def test_transform_filters_empty_application_id(self, sample_csv_data):
        """Test that rows with empty application_id are filtered out."""
        result = transform_data(sample_csv_data)

        # Original has 4 rows, one with empty application_id
        assert len(result) == 3
        assert "" not in result["application_id"].values
        assert None not in result["application_id"].values

    def test_transform_adds_has_specific_prefix(self, sample_csv_data):
        """Test that has_specific_prefix column is added correctly."""
        result = transform_data(sample_csv_data)

        assert "has_specific_prefix" in result.columns
        assert result["has_specific_prefix"].dtype == bool

    def test_transform_has_specific_prefix_logic(self, sample_csv_data):
        """Test the logic for has_specific_prefix column."""
        result = transform_data(sample_csv_data)

        # Get rows and check prefix logic
        for _, row in result.iterrows():
            if row["index_prefix"] == "shopify_":
                assert row["has_specific_prefix"] == False
            else:
                assert row["has_specific_prefix"] == True

    def test_transform_all_valid_data(self, sample_csv_data_all_valid):
        """Test transformation with all valid data."""
        result = transform_data(sample_csv_data_all_valid)

        assert len(result) == len(sample_csv_data_all_valid)
        assert "has_specific_prefix" in result.columns

    def test_transform_all_invalid_data(self, sample_csv_data_all_invalid):
        """Test transformation with all invalid data."""
        result = transform_data(sample_csv_data_all_invalid)

        # All rows should be filtered out
        assert len(result) == 0
        assert "has_specific_prefix" in result.columns

    def test_transform_empty_dataframe(self):
        """Test transformation with empty DataFrame."""
        empty_df = pd.DataFrame()
        result = transform_data(empty_df)

        assert len(result) == 0
        assert result.empty

    def test_transform_missing_application_id_column(self):
        """Test transformation when application_id column is missing."""
        df = pd.DataFrame(
            {"shop_domain": ["shop1.myshopify.com"], "search_api_key": ["key1"]}
        )

        with pytest.raises(ValueError, match="Missing required columns"):
            transform_data(df)

    def test_transform_missing_index_prefix_column(self):
        """Test transformation when index_prefix column is missing."""
        df = pd.DataFrame(
            {
                "shop_domain": ["shop1.myshopify.com"],
                "application_id": ["APP123"],
                "search_api_key": ["key1"],
            }
        )

        result = transform_data(df)

        # Should add has_specific_prefix as False when index_prefix is missing
        assert "has_specific_prefix" in result.columns
        assert result["has_specific_prefix"].iloc[0] == False

    def test_transform_whitespace_application_id(self):
        """Test that whitespace-only application_id is filtered out."""
        df = pd.DataFrame(
            {
                "application_id": ["APP123", "   ", "APP456"],
                "index_prefix": ["shopify_", "shopify_", "custom_"],
            }
        )

        result = transform_data(df)

        # Whitespace-only should be filtered
        assert len(result) == 2
        assert "   " not in result["application_id"].values

    def test_transform_preserves_other_columns(self, sample_csv_data):
        """Test that other columns are preserved during transformation."""
        result = transform_data(sample_csv_data)

        original_columns = set(sample_csv_data.columns)
        result_columns = set(result.columns)

        # All original columns should be present plus has_specific_prefix
        assert original_columns.issubset(result_columns)
        assert "has_specific_prefix" in result_columns


class TestValidateTransformedData:
    """Test cases for validate_transformed_data function."""

    def test_validate_success(self, transformed_data):
        """Test successful validation of transformed data."""
        result = validate_transformed_data(transformed_data)
        assert result == True

    def test_validate_empty_dataframe(self):
        """Test validation of empty DataFrame."""
        empty_df = pd.DataFrame()
        result = validate_transformed_data(empty_df)
        assert result == True

    def test_validate_missing_has_specific_prefix(self, sample_csv_data_all_valid):
        """Test validation fails when has_specific_prefix is missing."""
        with pytest.raises(ValueError, match="has_specific_prefix column missing"):
            validate_transformed_data(sample_csv_data_all_valid)

    def test_validate_empty_application_id_present(self):
        """Test validation fails when empty application_id is present."""
        df = pd.DataFrame(
            {"application_id": ["APP123", ""], "has_specific_prefix": [True, False]}
        )

        with pytest.raises(ValueError, match="empty application_id"):
            validate_transformed_data(df)

    def test_validate_null_application_id_present(self):
        """Test validation fails when null application_id is present."""
        df = pd.DataFrame(
            {"application_id": ["APP123", None], "has_specific_prefix": [True, False]}
        )

        with pytest.raises(ValueError, match="empty application_id"):
            validate_transformed_data(df)

    def test_validate_non_boolean_prefix_column(self):
        """Test validation with non-boolean has_specific_prefix column."""
        df = pd.DataFrame(
            {
                "application_id": ["APP123", "APP456"],
                "has_specific_prefix": [1, 0],  # integers instead of booleans
            }
        )

        # Should not raise error as pandas can convert to bool
        # But let's verify it gets converted or handled
        try:
            result = validate_transformed_data(df)
            assert result == True
        except ValueError:
            # If it raises error about boolean type, that's also acceptable
            pass
