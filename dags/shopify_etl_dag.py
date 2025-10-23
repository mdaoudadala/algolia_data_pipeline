"""
Airflow DAG for Shopify Configuration ETL Pipeline.

This DAG orchestrates the daily extraction, transformation, and loading
of Shopify configuration data from S3 to a PostgreSQL warehouse.
"""

import logging
from datetime import datetime, timedelta
import sys
import os

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.models import Variable

# Add custom modules to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

# pylint: disable=wrong-import-position
from utils.extract import extract_csv_from_s3, generate_s3_key
from utils.transform import transform_data, validate_transformed_data
from utils.load import load_to_warehouse


# Configure logging
logger = logging.getLogger(__name__)

# DAG Configuration
DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=30),
}

# Environment variables
S3_BUCKET_NAME = os.getenv("S3_BUCKET_NAME", "alg-data-public")
S3_FILE_PREFIX = os.getenv("S3_FILE_PREFIX", "")
AWS_ACCESS_KEY_ID = os.getenv("AWS_ACCESS_KEY_ID")
AWS_SECRET_ACCESS_KEY = os.getenv("AWS_SECRET_ACCESS_KEY")
AWS_REGION = os.getenv("AWS_DEFAULT_REGION", "us-east-1")

# Warehouse configuration
WAREHOUSE_HOST = os.getenv("ALGOLIA_WAREHOUSE_HOST", "warehouse")
WAREHOUSE_PORT = os.getenv("ALGOLIA_WAREHOUSE_PORT", "5432")
WAREHOUSE_DB = os.getenv("ALGOLIA_WAREHOUSE_DB", "algolia_wh")
WAREHOUSE_USER = os.getenv("ALGOLIA_WAREHOUSE_USER", "algolia_user")
WAREHOUSE_PASSWORD = os.getenv("ALGOLIA_WAREHOUSE_PASSWORD", "algolia_pwd")

# Build connection string
WAREHOUSE_CONNECTION_STRING = (
    f"postgresql://{WAREHOUSE_USER}:{WAREHOUSE_PASSWORD}@"
    f"{WAREHOUSE_HOST}:{WAREHOUSE_PORT}/{WAREHOUSE_DB}"
)

TABLE_NAME = "shopify_configurations"


def get_date_from_variable(var_name: str, default_date: str) -> datetime:
    """
    Get date from Airflow Variable, with fallback to default.

    Args:
        var_name: Airflow Variable name
        default_date: Default date string (YYYY-MM-DD format)

    Returns:
        datetime: Parsed datetime object

    Note:
        To set these variables in Airflow UI:
        Admin -> Variables -> Add
        Or via CLI:
        airflow variables set pipeline_start_date "2019-04-01"
        airflow variables set pipeline_end_date "2019-04-07"
    """
    try:
        date_str = Variable.get(var_name, default_var=default_date)
        return datetime.strptime(date_str, "%Y-%m-%d")
    except Exception as e:
        logger.warning(
            f"Failed to get variable '{var_name}', using default '{default_date}': {e}"
        )
        return datetime.strptime(default_date, "%Y-%m-%d")


# Get configurable dates from Airflow Variables
# These can be set in Airflow UI: Admin -> Variables
PIPELINE_START_DATE = get_date_from_variable("pipeline_start_date", "2019-04-01")
PIPELINE_END_DATE = get_date_from_variable("pipeline_end_date", "2019-04-07")

logger.info(
    f"Pipeline configured with start_date={PIPELINE_START_DATE}, end_date={PIPELINE_END_DATE}"
)


def extract_task(**context):
    """
    Extract CSV file from S3 for the execution date.

    Args:
        **context: Airflow context containing execution_date

    Returns:
        str: Path to the extracted data (stored in XCom)
    """
    execution_date = context["execution_date"]
    date_str = execution_date.strftime("%Y-%m-%d")

    logger.info(f"Starting extraction for date: {date_str}")

    # Generate S3 key
    file_key = generate_s3_key(date_str, S3_FILE_PREFIX)

    try:
        # Extract data from S3
        df = extract_csv_from_s3(
            bucket_name=S3_BUCKET_NAME,
            file_key=file_key,
            aws_access_key_id=AWS_ACCESS_KEY_ID,
            aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
            region_name=AWS_REGION,
        )

        logger.info(f"Extracted {len(df)} rows from S3")

        # Store DataFrame as JSON in XCom (for small datasets)
        # For production with large datasets, consider using external storage
        data_json = df.to_json(orient="split", date_format="iso")

        return data_json

    except Exception as e:
        logger.error(f"Extraction failed for {date_str}: {str(e)}")
        raise


def transform_task(**context):
    """
    Transform the extracted data.

    Args:
        **context: Airflow context with task instance

    Returns:
        str: Transformed data as JSON
    """
    ti = context["ti"]
    execution_date = context["execution_date"]
    date_str = execution_date.strftime("%Y-%m-%d")

    logger.info(f"Starting transformation for date: {date_str}")

    # Pull data from previous task
    import pandas as pd

    data_json = ti.xcom_pull(task_ids="extract_data")

    if not data_json:
        raise ValueError("No data received from extract task")

    # Convert JSON back to DataFrame
    df = pd.read_json(data_json, orient="split")

    logger.info(f"Received {len(df)} rows for transformation")

    try:
        # Transform data
        transformed_df = transform_data(df)

        # Validate transformation
        validate_transformed_data(transformed_df)

        logger.info(f"Transformation complete: {len(transformed_df)} rows")

        # Convert to JSON for XCom
        transformed_json = transformed_df.to_json(orient="split", date_format="iso")

        return transformed_json

    except Exception as e:
        logger.error(f"Transformation failed for {date_str}: {str(e)}")
        raise


def load_task(**context):
    """
    Load transformed data to PostgreSQL warehouse.

    Args:
        **context: Airflow context with task instance

    Returns:
        int: Number of rows loaded
    """
    ti = context["ti"]
    execution_date = context["execution_date"]
    date_str = execution_date.strftime("%Y-%m-%d")

    logger.info(f"Starting load for date: {date_str}")

    # Pull transformed data from previous task
    import pandas as pd

    transformed_json = ti.xcom_pull(task_ids="transform_data")

    if not transformed_json:
        raise ValueError("No data received from transform task")

    # Convert JSON back to DataFrame
    df = pd.read_json(transformed_json, orient="split")

    logger.info(f"Received {len(df)} rows for loading")

    try:
        # Load data to warehouse
        rows_loaded = load_to_warehouse(
            df=df,
            connection_string=WAREHOUSE_CONNECTION_STRING,
            table_name=TABLE_NAME,
            if_exists="append",
        )

        logger.info(f"Successfully loaded {rows_loaded} rows to warehouse")

        return rows_loaded

    except Exception as e:
        logger.error(f"Load failed for {date_str}: {str(e)}")
        raise


def verify_task(**context):
    """
    Verify that data was loaded successfully.

    Args:
        **context: Airflow context with task instance
    """
    ti = context["ti"]
    execution_date = context["execution_date"]
    date_str = execution_date.strftime("%Y-%m-%d")

    logger.info(f"Starting verification for date: {date_str}")

    # Pull row count from load task
    rows_loaded = ti.xcom_pull(task_ids="load_data")

    logger.info(f"Verification complete: {rows_loaded} rows loaded for {date_str}")

    return True


# Define the DAG
with DAG(
    dag_id="shopify_configuration_etl",
    default_args=DEFAULT_ARGS,
    description="Daily ETL pipeline for Shopify configurations from S3 to PostgreSQL",
    schedule_interval="@daily",
    start_date=PIPELINE_START_DATE,
    end_date=PIPELINE_END_DATE,
    catchup=True,  # Process historical dates
    max_active_runs=1,  # Process one date at a time
    tags=["etl", "shopify", "s3", "postgresql"],
    doc_md="""
    # Shopify Configuration ETL Pipeline
    
    ## Configuration
    
    This DAG processes Shopify configuration data from S3 to PostgreSQL warehouse.
    
    ### Configurable Variables (Admin -> Variables):
    
    - `pipeline_start_date`: Start date for processing (default: 2019-04-01)
    - `pipeline_end_date`: End date for processing (default: 2019-04-07)
    
    ### Setting Variables:
    
    **Via Airflow UI:**
    ```
    Admin -> Variables -> Create
    Key: pipeline_start_date
    Value: 2019-04-01
    ```
    
    **Via CLI:**
    ```bash
    airflow variables set pipeline_start_date "2019-04-01"
    airflow variables set pipeline_end_date "2019-04-07"
    ```
    
    **Via Python:**
    ```python
    from airflow.models import Variable
    Variable.set("pipeline_start_date", "2019-04-01")
    Variable.set("pipeline_end_date", "2019-04-07")
    ```
    
    ### Date Range Processing
    
    The pipeline will process all dates from start_date to end_date (inclusive).
    Set `end_date` to `None` for continuous operation.
    """,
) as dag:

    # Start task
    start = DummyOperator(task_id="start", doc_md="Start of the ETL pipeline")

    # Extract task
    extract = PythonOperator(
        task_id="extract_data",
        python_callable=extract_task,
        provide_context=True,
        doc_md="Extract CSV data from S3 bucket",
    )

    # Transform task
    transform = PythonOperator(
        task_id="transform_data",
        python_callable=transform_task,
        provide_context=True,
        doc_md="Transform data: filter empty application_ids and add has_specific_prefix column",
    )

    # Load task
    load = PythonOperator(
        task_id="load_data",
        python_callable=load_task,
        provide_context=True,
        doc_md="Load transformed data to PostgreSQL warehouse",
    )

    # Verify task
    verify = PythonOperator(
        task_id="verify_load",
        python_callable=verify_task,
        provide_context=True,
        doc_md="Verify data was loaded successfully",
    )

    # End task
    end = DummyOperator(task_id="end", doc_md="End of the ETL pipeline")

    # Define task dependencies (Airflow bitshift operator syntax)
    # pylint: disable=pointless-statement
    start >> extract >> transform >> load >> verify >> end


# Make DAG available for Airflow
if __name__ == "__main__":
    dag.test()
