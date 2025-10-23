"""
Configuration module for the Algolia Data Pipeline.
Manages environment variables and application settings.
"""

from typing import Optional
from pydantic_settings import BaseSettings, SettingsConfigDict
from pydantic import Field


class DatabaseConfig(BaseSettings):
    """Database configuration settings (aligned with gist)."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        populate_by_name=True,
    )

    host: str = Field(default="warehouse", alias="ALGOLIA_WAREHOUSE_HOST")
    port: int = Field(default=5432, alias="ALGOLIA_WAREHOUSE_PORT")
    database: str = Field(default="algolia_wh", alias="ALGOLIA_WAREHOUSE_DB")
    user: str = Field(default="algolia_user", alias="ALGOLIA_WAREHOUSE_USER")
    password: str = Field(default="algolia_pwd", alias="ALGOLIA_WAREHOUSE_PASSWORD")

    @property
    def connection_string(self) -> str:
        """Generate PostgreSQL connection string."""
        return f"postgresql://{self.user}:{self.password}@{self.host}:{self.port}/{self.database}"


class S3Config(BaseSettings):
    """S3 configuration settings."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        populate_by_name=True,
    )

    bucket_name: str = Field(default="alg-data-public", alias="S3_BUCKET_NAME")
    file_prefix: str = Field(default="", alias="S3_FILE_PREFIX")
    region: str = Field(default="us-east-1", alias="AWS_DEFAULT_REGION")
    access_key_id: Optional[str] = Field(default=None, alias="AWS_ACCESS_KEY_ID")
    secret_access_key: Optional[str] = Field(
        default=None, alias="AWS_SECRET_ACCESS_KEY"
    )


class PipelineConfig(BaseSettings):
    """Pipeline configuration settings."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        populate_by_name=True,
    )

    start_date: str = Field(default="2019-04-01", alias="START_DATE")
    end_date: str = Field(default="2019-04-07", alias="END_DATE")
    table_name: str = Field(default="shopify_configurations", alias="TABLE_NAME")


# Singleton instances
db_config = DatabaseConfig()
s3_config = S3Config()
pipeline_config = PipelineConfig()
