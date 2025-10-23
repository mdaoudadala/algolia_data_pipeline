"""
Load module for inserting data into PostgreSQL warehouse.
"""

import logging
from typing import Dict, Any
import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
from psycopg2 import sql
from sqlalchemy import create_engine


logger = logging.getLogger(__name__)


def load_to_warehouse(
    df: pd.DataFrame,
    connection_string: str,
    table_name: str = "shopify_configurations",
    if_exists: str = "append",
) -> int:
    """
    Load DataFrame to PostgreSQL warehouse using SQLAlchemy.

    Args:
        df: DataFrame to load
        connection_string: PostgreSQL connection string
        table_name: Target table name
        if_exists: How to behave if table exists ('fail', 'replace', 'append')

    Returns:
        int: Number of rows loaded

    Raises:
        ValueError: If DataFrame is empty or connection fails
    """
    if df.empty:
        logger.warning("DataFrame is empty, nothing to load")
        return 0

    logger.info(f"Loading {len(df)} rows to table {table_name}")

    try:
        # Create SQLAlchemy engine
        engine = create_engine(connection_string)

        # Add ingestion timestamp if not present
        if "ingestion_time" not in df.columns:
            df["ingestion_time"] = pd.Timestamp.now()

        # Load data to PostgreSQL
        rows_loaded = df.to_sql(
            name=table_name,
            con=engine,
            if_exists=if_exists,
            index=False,
            method="multi",
            chunksize=1000,
        )

        # If to_sql returns None, use the length of the DataFrame
        rows_loaded = rows_loaded if rows_loaded is not None else len(df)

        logger.info(f"Successfully loaded {rows_loaded} rows to {table_name}")

        # Dispose of the engine
        engine.dispose()

        return rows_loaded

    except Exception as e:
        logger.error(f"Error loading data to warehouse: {str(e)}")
        raise


def load_to_warehouse_batch(
    df: pd.DataFrame,
    db_config: Dict[str, Any],
    table_name: str = "shopify_configurations",
    batch_size: int = 1000,
) -> int:
    """
    Load DataFrame to PostgreSQL warehouse using batch inserts with psycopg2.
    This method provides better performance and control for large datasets.

    Args:
        df: DataFrame to load
        db_config: Database configuration dictionary with keys:
                  host, port, database, user, password
        table_name: Target table name
        batch_size: Number of rows to insert per batch

    Returns:
        int: Number of rows loaded

    Raises:
        ValueError: If DataFrame is empty or connection fails
    """
    if df.empty:
        logger.warning("DataFrame is empty, nothing to load")
        return 0

    logger.info(f"Loading {len(df)} rows to table {table_name} using batch insert")

    conn = None
    cursor = None

    try:
        # Connect to PostgreSQL
        conn = psycopg2.connect(**db_config)
        cursor = conn.cursor()

        # Add ingestion timestamp if not present
        if "ingestion_time" not in df.columns:
            df["ingestion_time"] = pd.Timestamp.now()

        # Prepare column names and values
        columns = list(df.columns)

        # Convert DataFrame to list of tuples
        values = [tuple(row) for row in df.to_numpy()]

        # Build INSERT query with ON CONFLICT handling (upsert)
        # Dynamic UPDATE clause based on DataFrame columns (excluding primary keys)
        excluded_from_update = ["shop_domain", "application_id", "id", "db_id"]
        update_columns = [col for col in columns if col not in excluded_from_update]

        update_clause = sql.SQL(", ").join(
            [
                sql.SQL("{col} = EXCLUDED.{col}").format(col=sql.Identifier(col))
                for col in update_columns
            ]
        )

        insert_query = sql.SQL(
            """
            INSERT INTO {table} ({fields})
            VALUES %s
            ON CONFLICT (shop_domain, application_id, id)
            DO UPDATE SET {updates}
            """
        ).format(
            table=sql.Identifier(table_name),
            fields=sql.SQL(", ").join(map(sql.Identifier, columns)),
            updates=update_clause,
        )

        # Execute batch insert
        execute_values(cursor, insert_query, values, page_size=batch_size)

        # Commit transaction
        conn.commit()

        rows_loaded = len(df)
        logger.info(f"Successfully loaded {rows_loaded} rows to {table_name}")

        return rows_loaded

    except psycopg2.Error as e:
        if conn:
            conn.rollback()
        logger.error(f"Database error loading data: {str(e)}")
        raise
    except Exception as e:
        if conn:
            conn.rollback()
        logger.error(f"Error loading data to warehouse: {str(e)}")
        raise
    finally:
        if cursor:
            cursor.close()
        if conn:
            conn.close()


def verify_load(
    connection_string: str,
    table_name: str = "shopify_configurations",
    expected_count: int = None,
) -> Dict[str, Any]:
    """
    Verify that data was loaded correctly to the warehouse.

    Args:
        connection_string: PostgreSQL connection string
        table_name: Target table name
        expected_count: Expected number of rows (optional)

    Returns:
        dict: Statistics about loaded data
    """
    try:
        engine = create_engine(connection_string)

        # Get row count
        query = f"SELECT COUNT(*) as count FROM {table_name}"
        result = pd.read_sql(query, engine)
        actual_count = result["count"].iloc[0]

        # Get statistics
        stats_query = f"""
            SELECT 
                COUNT(*) as total_rows,
                COUNT(DISTINCT application_id) as unique_applications,
                SUM(CASE WHEN has_specific_prefix THEN 1 ELSE 0 END) as specific_prefix_count,
                MIN(ingestion_time) as first_ingestion,
                MAX(ingestion_time) as last_ingestion
            FROM {table_name}
        """
        stats = pd.read_sql(stats_query, engine)

        engine.dispose()

        result_dict = {
            "total_rows": int(stats["total_rows"].iloc[0]),
            "unique_applications": int(stats["unique_applications"].iloc[0]),
            "specific_prefix_count": int(stats["specific_prefix_count"].iloc[0]),
            "first_ingestion": stats["first_ingestion"].iloc[0],
            "last_ingestion": stats["last_ingestion"].iloc[0],
        }

        if expected_count is not None:
            result_dict["expected_count"] = expected_count
            result_dict["count_matches"] = actual_count == expected_count

        logger.info(f"Verification complete: {result_dict}")

        return result_dict

    except Exception as e:
        logger.error(f"Error verifying load: {str(e)}")
        raise
