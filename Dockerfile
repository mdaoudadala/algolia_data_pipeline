# Using Apache Airflow 2.11.0 (latest stable version)
# Provides latest features and security patches
FROM apache/airflow:2.11.0-python3.11

USER root

# Set environment variables as per gist
ENV DEBIAN_FRONTEND=noninteractive \
    TERM=linux \
    AIRFLOW_GPL_UNIDECODE=yes

# Install system dependencies
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
    build-essential \
    curl \
    libpq-dev \
    postgresql-client \
    && apt-get autoremove -yqq --purge \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

USER airflow

# Copy requirements file
COPY requirements.txt /requirements.txt

# Install Python dependencies using Airflow constraints
# This ensures compatibility with Airflow 2.11.0 and Python 3.11
ENV AIRFLOW_VERSION=2.11.0
ENV PYTHON_VERSION=3.11
ENV CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

RUN pip install --no-cache-dir -r /requirements.txt --constraint "${CONSTRAINT_URL}"

# Copy custom modules and configurations
COPY --chown=airflow:root ./dags /opt/airflow/dags
COPY --chown=airflow:root ./plugins /opt/airflow/plugins
COPY --chown=airflow:root ./config /opt/airflow/config

# Set Python path
ENV PYTHONPATH="/opt/airflow/dags:/opt/airflow/plugins"

