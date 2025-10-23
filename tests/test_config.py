"""
Unit tests for the configuration module.
"""

import pytest
import os
from unittest.mock import patch

import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from config.config import DatabaseConfig, S3Config, PipelineConfig


class TestDatabaseConfig:
    """Test cases for DatabaseConfig."""

    def test_database_config_defaults(self):
        """Test default database configuration values."""
        with patch.dict(os.environ, {}, clear=True):
            config = DatabaseConfig()

            assert config.host == "warehouse"
            assert config.port == 5432
            assert config.database == "algolia_wh"
            assert config.user == "algolia_user"
            assert config.password == "algolia_pwd"

    def test_database_config_from_env(self):
        """Test database configuration from environment variables."""
        env_vars = {
            "ALGOLIA_WAREHOUSE_HOST": "custom-host",
            "ALGOLIA_WAREHOUSE_PORT": "5433",
            "ALGOLIA_WAREHOUSE_DB": "custom_db",
            "ALGOLIA_WAREHOUSE_USER": "custom_user",
            "ALGOLIA_WAREHOUSE_PASSWORD": "custom_pass",
        }

        with patch.dict(os.environ, env_vars):
            config = DatabaseConfig()

            assert config.host == "custom-host"
            assert config.port == 5433
            assert config.database == "custom_db"
            assert config.user == "custom_user"
            assert config.password == "custom_pass"

    def test_connection_string(self):
        """Test connection string generation."""
        with patch.dict(os.environ, {}, clear=True):
            config = DatabaseConfig()
            conn_str = config.connection_string

            expected = "postgresql://algolia_user:algolia_pwd@warehouse:5432/algolia_wh"
            assert conn_str == expected


class TestS3Config:
    """Test cases for S3Config."""

    def test_s3_config_defaults(self):
        """Test default S3 configuration values."""
        with patch.dict(os.environ, {}, clear=True):
            config = S3Config()

            assert config.bucket_name == "alg-data-public"
            assert config.file_prefix == ""
            assert config.region == "us-east-1"
            assert config.access_key_id is None
            assert config.secret_access_key is None

    def test_s3_config_from_env(self):
        """Test S3 configuration from environment variables."""
        env_vars = {
            "S3_BUCKET_NAME": "custom-bucket",
            "S3_FILE_PREFIX": "data/",
            "AWS_DEFAULT_REGION": "us-west-2",
            "AWS_ACCESS_KEY_ID": "test_key",
            "AWS_SECRET_ACCESS_KEY": "test_secret",
        }

        with patch.dict(os.environ, env_vars, clear=True):
            config = S3Config()

            assert config.bucket_name == "custom-bucket"
            assert config.file_prefix == "data/"
            assert config.region == "us-west-2"
            assert config.access_key_id == "test_key"
            assert config.secret_access_key == "test_secret"


class TestPipelineConfig:
    """Test cases for PipelineConfig."""

    def test_pipeline_config_defaults(self):
        """Test default pipeline configuration values."""
        with patch.dict(os.environ, {}, clear=True):
            config = PipelineConfig()

            assert config.start_date == "2019-04-01"
            assert config.end_date == "2019-04-07"
            assert config.table_name == "shopify_configurations"

    def test_pipeline_config_from_env(self):
        """Test pipeline configuration from environment variables."""
        env_vars = {
            "START_DATE": "2020-01-01",
            "END_DATE": "2020-01-31",
            "TABLE_NAME": "custom_table",
        }

        with patch.dict(os.environ, env_vars):
            config = PipelineConfig()

            assert config.start_date == "2020-01-01"
            assert config.end_date == "2020-01-31"
            assert config.table_name == "custom_table"
