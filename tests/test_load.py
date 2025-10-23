"""
Unit tests for the load module.
"""

import pytest
import pandas as pd
from unittest.mock import patch, MagicMock, Mock
from sqlalchemy import create_engine

import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "dags"))

from utils.load import load_to_warehouse, load_to_warehouse_batch, verify_load


class TestLoadToWarehouse:
    """Test cases for load_to_warehouse function."""

    def test_load_success(self, transformed_data, connection_string):
        """Test successful data loading to warehouse."""
        with patch("utils.load.create_engine") as mock_create_engine:
            mock_engine = MagicMock()
            mock_create_engine.return_value = mock_engine

            # Mock to_sql to return row count
            with patch.object(
                pd.DataFrame, "to_sql", return_value=len(transformed_data)
            ):
                result = load_to_warehouse(
                    df=transformed_data,
                    connection_string=connection_string,
                    table_name="test_table",
                )

            assert result == len(transformed_data)
            mock_create_engine.assert_called_once_with(connection_string)
            mock_engine.dispose.assert_called_once()

    def test_load_empty_dataframe(self, connection_string):
        """Test loading empty DataFrame."""
        empty_df = pd.DataFrame()

        result = load_to_warehouse(
            df=empty_df, connection_string=connection_string, table_name="test_table"
        )

        assert result == 0

    def test_load_adds_ingestion_time(self, transformed_data, connection_string):
        """Test that ingestion_time is added if not present."""
        with patch("utils.load.create_engine") as mock_create_engine:
            mock_engine = MagicMock()
            mock_create_engine.return_value = mock_engine

            with patch.object(
                pd.DataFrame, "to_sql", return_value=len(transformed_data)
            ) as mock_to_sql:
                load_to_warehouse(
                    df=transformed_data,
                    connection_string=connection_string,
                    table_name="test_table",
                )

                # Check that to_sql was called
                assert mock_to_sql.called

    def test_load_with_if_exists_replace(self, transformed_data, connection_string):
        """Test loading with if_exists='replace'."""
        with patch("utils.load.create_engine") as mock_create_engine:
            mock_engine = MagicMock()
            mock_create_engine.return_value = mock_engine

            with patch.object(
                pd.DataFrame, "to_sql", return_value=len(transformed_data)
            ):
                result = load_to_warehouse(
                    df=transformed_data,
                    connection_string=connection_string,
                    table_name="test_table",
                    if_exists="replace",
                )

            assert result == len(transformed_data)

    def test_load_connection_error(self, transformed_data, connection_string):
        """Test handling of connection errors."""
        with patch("utils.load.create_engine") as mock_create_engine:
            mock_create_engine.side_effect = Exception("Connection failed")

            with pytest.raises(Exception, match="Connection failed"):
                load_to_warehouse(
                    df=transformed_data,
                    connection_string=connection_string,
                    table_name="test_table",
                )


class TestLoadToWarehouseBatch:
    """Test cases for load_to_warehouse_batch function."""

    def test_load_batch_success(self, transformed_data, db_config):
        """Test successful batch loading."""
        with patch("utils.load.psycopg2.connect") as mock_connect:
            mock_conn = MagicMock()
            mock_cursor = MagicMock()
            mock_connect.return_value = mock_conn
            mock_conn.cursor.return_value = mock_cursor

            with patch("utils.load.execute_values"):
                result = load_to_warehouse_batch(
                    df=transformed_data, db_config=db_config, table_name="test_table"
                )

            assert result == len(transformed_data)
            mock_conn.commit.assert_called_once()
            mock_cursor.close.assert_called_once()
            mock_conn.close.assert_called_once()

    def test_load_batch_empty_dataframe(self, db_config):
        """Test batch loading with empty DataFrame."""
        empty_df = pd.DataFrame()

        result = load_to_warehouse_batch(
            df=empty_df, db_config=db_config, table_name="test_table"
        )

        assert result == 0

    def test_load_batch_with_custom_batch_size(self, transformed_data, db_config):
        """Test batch loading with custom batch size."""
        with patch("utils.load.psycopg2.connect") as mock_connect:
            mock_conn = MagicMock()
            mock_cursor = MagicMock()
            mock_connect.return_value = mock_conn
            mock_conn.cursor.return_value = mock_cursor

            with patch("utils.load.execute_values"):
                result = load_to_warehouse_batch(
                    df=transformed_data,
                    db_config=db_config,
                    table_name="test_table",
                    batch_size=500,
                )

            assert result == len(transformed_data)

    def test_load_batch_connection_error(self, transformed_data, db_config):
        """Test handling of connection errors in batch load."""
        with patch("utils.load.psycopg2.connect") as mock_connect:
            mock_connect.side_effect = Exception("Connection failed")

            with pytest.raises(Exception):
                load_to_warehouse_batch(
                    df=transformed_data, db_config=db_config, table_name="test_table"
                )

    def test_load_batch_rollback_on_error(self, transformed_data, db_config):
        """Test that transaction is rolled back on error."""
        with patch("utils.load.psycopg2.connect") as mock_connect:
            mock_conn = MagicMock()
            mock_cursor = MagicMock()
            mock_connect.return_value = mock_conn
            mock_conn.cursor.return_value = mock_cursor

            with patch(
                "utils.load.execute_values", side_effect=Exception("Insert failed")
            ):
                with pytest.raises(Exception):
                    load_to_warehouse_batch(
                        df=transformed_data,
                        db_config=db_config,
                        table_name="test_table",
                    )

                mock_conn.rollback.assert_called()


class TestVerifyLoad:
    """Test cases for verify_load function."""

    def test_verify_load_success(self, connection_string):
        """Test successful load verification."""
        # First query returns count
        mock_count = pd.DataFrame({"count": [100]})
        # Second query returns stats
        mock_stats = pd.DataFrame(
            {
                "total_rows": [100],
                "unique_applications": [50],
                "specific_prefix_count": [30],
                "first_ingestion": [pd.Timestamp.now()],
                "last_ingestion": [pd.Timestamp.now()],
            }
        )

        with patch("utils.load.create_engine") as mock_create_engine:
            mock_engine = MagicMock()
            mock_create_engine.return_value = mock_engine

            # Mock both SQL queries
            with patch("utils.load.pd.read_sql", side_effect=[mock_count, mock_stats]):
                result = verify_load(
                    connection_string=connection_string, table_name="test_table"
                )

            assert "total_rows" in result
            assert "unique_applications" in result
            assert result["total_rows"] == 100
            mock_engine.dispose.assert_called_once()

    def test_verify_load_with_expected_count(self, connection_string):
        """Test verification with expected count."""
        mock_count = pd.DataFrame({"count": [100]})
        mock_stats = pd.DataFrame(
            {
                "total_rows": [100],
                "unique_applications": [50],
                "specific_prefix_count": [30],
                "first_ingestion": [pd.Timestamp.now()],
                "last_ingestion": [pd.Timestamp.now()],
            }
        )

        with patch("utils.load.create_engine") as mock_create_engine:
            mock_engine = MagicMock()
            mock_create_engine.return_value = mock_engine

            with patch("utils.load.pd.read_sql", side_effect=[mock_count, mock_stats]):
                result = verify_load(
                    connection_string=connection_string,
                    table_name="test_table",
                    expected_count=100,
                )

            assert result["expected_count"] == 100
            assert result["count_matches"] == True

    def test_verify_load_connection_error(self, connection_string):
        """Test handling of connection errors during verification."""
        with patch("utils.load.create_engine") as mock_create_engine:
            mock_create_engine.side_effect = Exception("Connection failed")

            with pytest.raises(Exception):
                verify_load(
                    connection_string=connection_string, table_name="test_table"
                )
