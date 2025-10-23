"""
Extract module for downloading CSV files from S3.
"""

import logging
from typing import Optional
from io import StringIO
import pandas as pd
import boto3
from botocore.exceptions import ClientError, NoCredentialsError


logger = logging.getLogger(__name__)


def extract_csv_from_s3(
    bucket_name: str,
    file_key: str,
    aws_access_key_id: Optional[str] = None,
    aws_secret_access_key: Optional[str] = None,
    region_name: str = "us-east-1",
) -> pd.DataFrame:
    """
    Extract CSV file from S3 bucket and return as pandas DataFrame.

    Args:
        bucket_name: Name of the S3 bucket
        file_key: Key (path) of the file in S3
        aws_access_key_id: AWS access key (optional for public buckets)
        aws_secret_access_key: AWS secret key (optional for public buckets)
        region_name: AWS region name

    Returns:
        pd.DataFrame: DataFrame containing the CSV data

    Raises:
        ClientError: If there's an error accessing S3
        ValueError: If the file cannot be parsed as CSV
    """
    logger.info(f"Extracting file {file_key} from bucket {bucket_name}")

    try:
        # Initialize S3 client
        if aws_access_key_id and aws_secret_access_key:
            s3_client = boto3.client(
                "s3",
                aws_access_key_id=aws_access_key_id,
                aws_secret_access_key=aws_secret_access_key,
                region_name=region_name,
            )
        else:
            # For public buckets or when using IAM roles
            s3_client = boto3.client("s3", region_name=region_name)
            # Configure for anonymous access (public bucket)
            s3_client._request_signer.sign = lambda *args, **kwargs: None

        # Download file content
        try:
            response = s3_client.get_object(Bucket=bucket_name, Key=file_key)
            file_content = response["Body"].read().decode("utf-8")
        except ClientError as e:
            if e.response["Error"]["Code"] == "NoSuchKey":
                logger.error(f"File {file_key} not found in bucket {bucket_name}")
                raise ValueError(f"File {file_key} does not exist in S3 bucket") from e
            raise

        # Parse CSV content
        df = pd.read_csv(StringIO(file_content))

        logger.info(f"Successfully extracted {len(df)} rows from {file_key}")
        return df

    except NoCredentialsError:
        logger.error("AWS credentials not found")
        raise
    except ClientError as e:
        logger.error(f"Error accessing S3: {str(e)}")
        raise
    except pd.errors.ParserError as e:
        logger.error(f"Error parsing CSV file: {str(e)}")
        raise ValueError(f"Invalid CSV format: {str(e)}") from e
    except Exception as e:
        logger.error(f"Unexpected error during extraction: {str(e)}")
        raise


def generate_s3_key(date_str: str, prefix: str = "") -> str:
    """
    Generate S3 file key from date string.

    Args:
        date_str: Date in YYYY-MM-DD format
        prefix: Optional prefix for the file path

    Returns:
        str: Full S3 key for the file
    """
    filename = f"{date_str}.csv"
    if prefix:
        return f"{prefix.rstrip('/')}/{filename}"
    return filename
