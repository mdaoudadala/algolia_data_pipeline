"""
Transform module for processing and cleaning CSV data.
"""

import logging

import pandas as pd


logger = logging.getLogger(__name__)


def transform_data(df: pd.DataFrame) -> pd.DataFrame:
    """
    Transform the extracted data according to business rules:
    1. Filter out rows with empty application_id
    2. Add has_specific_prefix column based on index_prefix value

    Args:
        df: Input DataFrame

    Returns:
        pd.DataFrame: Transformed DataFrame

    Raises:
        ValueError: If required columns are missing
    """
    if df.empty:
        logger.warning("Input DataFrame is empty")
        return df

    logger.info(f"Starting transformation with {len(df)} rows")

    # Validate required columns
    required_columns = ["application_id"]
    missing_columns = [col for col in required_columns if col not in df.columns]
    if missing_columns:
        raise ValueError(f"Missing required columns: {missing_columns}")

    # Create a copy to avoid modifying the original DataFrame
    transformed_df = df.copy()

    # Step 1: Filter out rows with empty application_id
    initial_count = len(transformed_df)

    # Remove rows where application_id is null, empty string, or whitespace only
    transformed_df = transformed_df[
        transformed_df["application_id"].notna()
        & (transformed_df["application_id"].astype(str).str.strip() != "")
    ]

    filtered_count = initial_count - len(transformed_df)
    logger.info(f"Filtered out {filtered_count} rows with empty application_id")

    # Step 2: Add has_specific_prefix column
    # Check if index_prefix column exists
    if "index_prefix" in transformed_df.columns:
        # Set to True if index_prefix differs from 'shopify_', else False
        transformed_df["has_specific_prefix"] = (
            transformed_df["index_prefix"].astype(str).str.strip() != "shopify_"
        )
    else:
        # If index_prefix column doesn't exist, set all to False
        logger.warning(
            "index_prefix column not found, setting has_specific_prefix to False for all rows"
        )
        transformed_df["has_specific_prefix"] = False

    logger.info(f"Transformation completed. Output: {len(transformed_df)} rows")
    logger.info(
        f"Prefix statistics - Specific prefix: "
        f"{transformed_df['has_specific_prefix'].sum()}, "
        f"Default prefix: {(~transformed_df['has_specific_prefix']).sum()}"
    )

    return transformed_df


def validate_transformed_data(df: pd.DataFrame) -> bool:
    """
    Validate that the transformed data meets all requirements.

    Args:
        df: Transformed DataFrame

    Returns:
        bool: True if validation passes

    Raises:
        ValueError: If validation fails
    """
    if df.empty:
        logger.warning("DataFrame is empty after transformation")
        return True

    # Check that has_specific_prefix column exists
    if "has_specific_prefix" not in df.columns:
        raise ValueError("has_specific_prefix column missing after transformation")

    # Check that no empty application_ids remain
    empty_app_ids = df[
        df["application_id"].isna()
        | (df["application_id"].astype(str).str.strip() == "")
    ]

    if not empty_app_ids.empty:
        raise ValueError(
            f"Found {len(empty_app_ids)} rows with empty application_id after transformation"
        )

    # Check that has_specific_prefix is boolean
    if not pd.api.types.is_bool_dtype(df["has_specific_prefix"]):
        # Try to convert to boolean
        try:
            df["has_specific_prefix"] = df["has_specific_prefix"].astype(bool)
        except (ValueError, TypeError) as exc:
            raise ValueError("has_specific_prefix column must be boolean type") from exc

    logger.info("Data validation passed")
    return True
