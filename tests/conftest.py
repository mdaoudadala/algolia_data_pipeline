"""
Pytest configuration and fixtures for the test suite.
"""

import pytest
import pandas as pd
from unittest.mock import MagicMock


@pytest.fixture
def sample_csv_data():
    """Fixture providing sample CSV data as a pandas DataFrame."""
    data = {
        "shop_domain": [
            "shop1.myshopify.com",
            "shop2.myshopify.com",
            "shop3.myshopify.com",
            "shop4.myshopify.com",
        ],
        "application_id": ["APP123", "APP456", "", "APP789"],
        "search_api_key": ["key1", "key2", "key3", "key4"],
        "index_prefix": ["shopify_", "custom_prefix_", "shopify_", "another_"],
        "created_at": [
            "2019-04-01 10:00:00",
            "2019-04-01 11:00:00",
            "2019-04-01 12:00:00",
            "2019-04-01 13:00:00",
        ],
        "updated_at": [
            "2019-04-01 10:00:00",
            "2019-04-01 11:00:00",
            "2019-04-01 12:00:00",
            "2019-04-01 13:00:00",
        ],
    }
    return pd.DataFrame(data)


@pytest.fixture
def sample_csv_data_all_valid():
    """Fixture providing sample CSV data with all valid entries."""
    data = {
        "shop_domain": ["shop1.myshopify.com", "shop2.myshopify.com"],
        "application_id": ["APP123", "APP456"],
        "search_api_key": ["key1", "key2"],
        "index_prefix": ["shopify_", "custom_prefix_"],
        "created_at": ["2019-04-01 10:00:00", "2019-04-01 11:00:00"],
        "updated_at": ["2019-04-01 10:00:00", "2019-04-01 11:00:00"],
    }
    return pd.DataFrame(data)


@pytest.fixture
def sample_csv_data_all_invalid():
    """Fixture providing sample CSV data with all invalid entries."""
    data = {
        "shop_domain": ["shop1.myshopify.com", "shop2.myshopify.com"],
        "application_id": ["", None],
        "search_api_key": ["key1", "key2"],
        "index_prefix": ["shopify_", "custom_prefix_"],
        "created_at": ["2019-04-01 10:00:00", "2019-04-01 11:00:00"],
        "updated_at": ["2019-04-01 10:00:00", "2019-04-01 11:00:00"],
    }
    return pd.DataFrame(data)


@pytest.fixture
def transformed_data():
    """Fixture providing transformed data."""
    data = {
        "shop_domain": [
            "shop1.myshopify.com",
            "shop2.myshopify.com",
            "shop4.myshopify.com",
        ],
        "application_id": ["APP123", "APP456", "APP789"],
        "search_api_key": ["key1", "key2", "key4"],
        "index_prefix": ["shopify_", "custom_prefix_", "another_"],
        "has_specific_prefix": [False, True, True],
        "created_at": [
            "2019-04-01 10:00:00",
            "2019-04-01 11:00:00",
            "2019-04-01 13:00:00",
        ],
        "updated_at": [
            "2019-04-01 10:00:00",
            "2019-04-01 11:00:00",
            "2019-04-01 13:00:00",
        ],
    }
    return pd.DataFrame(data)


@pytest.fixture
def db_config():
    """Fixture providing database configuration."""
    return {
        "host": "localhost",
        "port": 5432,
        "database": "test_warehouse",
        "user": "test_user",
        "password": "test_password",
    }


@pytest.fixture
def connection_string(db_config):
    """Fixture providing database connection string."""
    return (
        f"postgresql://{db_config['user']}:{db_config['password']}@"
        f"{db_config['host']}:{db_config['port']}/{db_config['database']}"
    )


@pytest.fixture
def mock_s3_client():
    """Fixture providing a mocked S3 client."""
    mock_client = MagicMock()
    return mock_client
