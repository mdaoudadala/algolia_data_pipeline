# Algolia Shopify Configuration ETL Pipeline

A production-ready data pipeline for extracting, transforming, and loading Shopify configuration data from S3 to PostgreSQL, orchestrated with Apache Airflow.

## 📋 Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Features](#features)
- [Prerequisites](#prerequisites)
- [Quick Start](#quick-start)
- [Configuration](#configuration)
- [Running the Pipeline](#running-the-pipeline)
- [Testing](#testing)
- [Project Structure](#project-structure)
- [Data Flow](#data-flow)
- [Monitoring](#monitoring)
- [Maintenance](#maintenance)
- [Troubleshooting](#troubleshooting)
- [Production Considerations](#production-considerations)
- [Contributing](#contributing)

## 🔍 Overview

This pipeline processes daily CSV files containing Shopify configurations from an S3 bucket, transforms the data according to business rules, and loads it into a PostgreSQL data warehouse.

**Pipeline Steps:**
1. **Extract**: Download CSV files from S3 bucket `alg-data-public`
2. **Transform**: Filter invalid records and add computed columns
3. **Load**: Insert data into PostgreSQL warehouse

**Processing Period**: 2019-04-01 to 2019-04-07 (configurable)

## 🏗️ Architecture

```
┌─────────────┐         ┌──────────────┐         ┌─────────────┐
│   S3 Bucket │ ───────>│   Apache     │────────>│ PostgreSQL  │
│  (CSV Files)│         │   Airflow    │         │  Warehouse  │
└─────────────┘         └──────────────┘         └─────────────┘
                              │
                              ├─ Scheduler
                              ├─ Webserver (UI)
                              ├─ Worker(s)
                              └─ Redis (Message Broker)
```

### Components

- **Apache Airflow 2.11.0**: Workflow orchestration (latest stable)
- **CeleryExecutor**: Distributed task execution
- **Redis**: Message broker for Celery
- **PostgreSQL**: 
  - Airflow metadata database
  - Data warehouse (separate instance)
- **Docker & Docker Compose**: Containerization

## ✨ Features

- ✅ **Production-Ready**: Comprehensive error handling, logging, and monitoring
- ✅ **Scalable**: Celery executor allows horizontal scaling of workers
- ✅ **Testable**: 93%+ test coverage with pytest
- ✅ **Configurable**: Environment-based configuration management
- ✅ **Resilient**: Automatic retries and failure handling
- ✅ **Observable**: Detailed logging and Airflow UI monitoring
- ✅ **Idempotent**: Safe to re-run for the same date
- ✅ **Data Quality**: Built-in validation and verification steps

## 📦 Prerequisites

- **Docker**: Version 20.10 or higher
- **Docker Compose**: Version 2.0 or higher
- **Minimum System Requirements**:
  - 4 GB RAM
  - 10 GB disk space
  - 2 CPU cores

## 🚀 Quick Start

### 1. Clone the Repository

```bash
git clone <repository-url>
cd algolia_data_pipeline
```

### 2. Set Up Environment Variables

```bash
# Copy the example environment file
cp .env.example .env

# Edit .env with your configurations (optional for defaults)
nano .env
```

### 3. Build and Start the Services

```bash
# Build the Docker images
docker compose build

# Start all services
docker compose up -d

# Wait for services to be healthy (30-60 seconds)
docker compose ps
```

### 4. Access the Airflow UI

Open your browser and navigate to:
```
http://localhost:8080
```

**Default Credentials:**
- Username: `airflow`
- Password: `airflow`

### 5. Enable the DAG

1. Log in to the Airflow UI
2. Find the DAG: `shopify_configuration_etl`
3. Toggle it to "On" (paused -> active)
4. The pipeline will automatically start processing historical dates

## ⚙️ Configuration

### Environment Variables

Create a `.env` file in the project root (see `.env.example`):

```bash
# Airflow Configuration
AIRFLOW_UID=50000
_AIRFLOW_WWW_USER_USERNAME=airflow
_AIRFLOW_WWW_USER_PASSWORD=airflow

# Warehouse Database
WAREHOUSE_HOST=warehouse
WAREHOUSE_PORT=5432
WAREHOUSE_DB=algolia_wh
WAREHOUSE_USER=algolia_user
WAREHOUSE_PASSWORD=algolia_pwd

# S3 Configuration
S3_BUCKET_NAME=alg-data-public
S3_FILE_PREFIX=
AWS_DEFAULT_REGION=us-east-1

# Optional: AWS Credentials (for private buckets)
# AWS_ACCESS_KEY_ID=your_access_key
# AWS_SECRET_ACCESS_KEY=your_secret_key

# Pipeline Configuration
START_DATE=2019-04-01
END_DATE=2019-04-07
TABLE_NAME=shopify_configurations
```

### Database Schema

The warehouse table schema (`shopify_configurations`):

```sql
CREATE TABLE IF NOT EXISTS shopify_configurations (
    -- Primary key (auto-generated)
    db_id SERIAL PRIMARY KEY,
    
    -- Original columns from CSV (22 columns in order)
    id VARCHAR(255),
    shop_domain VARCHAR(255),
    application_id VARCHAR(255) NOT NULL,
    autocomplete_enabled BOOLEAN,
    user_created_at_least_one_qr BOOLEAN,
    nbr_merchandised_queries INTEGER,
    nbrs_pinned_items VARCHAR(100),
    showing_logo BOOLEAN,
    has_changed_sort_orders BOOLEAN,
    analytics_enabled BOOLEAN,
    use_metafields BOOLEAN,
    nbr_metafields NUMERIC,
    use_default_colors BOOLEAN,
    show_products BOOLEAN,
    instant_search_enabled BOOLEAN,
    instant_search_enabled_on_collection BOOLEAN,
    only_using_faceting_on_collection BOOLEAN,
    use_merchandising_for_collection BOOLEAN,
    index_prefix VARCHAR(255),
    indexing_paused BOOLEAN,
    install_channel VARCHAR(100),
    export_date VARCHAR(50),
    
    -- Computed column (from assignment requirement)
    has_specific_prefix BOOLEAN NOT NULL,
    
    -- Audit column
    ingestion_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    
    -- Unique constraint
    CONSTRAINT unique_shop_config UNIQUE (shop_domain, application_id, id)
);

-- Performance indexes
CREATE INDEX IF NOT EXISTS idx_application_id ON shopify_configurations(application_id);
CREATE INDEX IF NOT EXISTS idx_shop_domain ON shopify_configurations(shop_domain);
CREATE INDEX IF NOT EXISTS idx_export_date ON shopify_configurations(export_date);
CREATE INDEX IF NOT EXISTS idx_has_specific_prefix ON shopify_configurations(has_specific_prefix);
CREATE INDEX IF NOT EXISTS idx_ingestion_time ON shopify_configurations(ingestion_time);
```

## 🏃 Running the Pipeline

### Manual Trigger

To manually trigger the pipeline for a specific date:

```bash
# Trigger via Airflow CLI
docker compose run airflow-cli dags trigger shopify_configuration_etl \
  --exec-date 2019-04-01

# Or use the Airflow UI:
# 1. Navigate to DAGs page
# 2. Click on "shopify_configuration_etl"
# 3. Click "Trigger DAG" and select the execution date
```

### View Logs

```bash
# View all logs
docker compose logs -f

# View specific service logs
docker compose logs -f airflow-webserver
docker compose logs -f airflow-scheduler
docker compose logs -f airflow-worker

# View DAG run logs in Airflow UI:
# Navigate to DAG -> Graph View -> Click on task -> View Log
```

### Stop the Pipeline

```bash
# Stop all services
docker compose down

# Stop and remove volumes (clean slate)
docker compose down -v
```

## 🧪 Testing

### Run All Tests

```bash
# Install dependencies (if running locally)
pip install -r requirements.txt

# Run tests with coverage
pytest

# Run tests in Docker
docker compose run --rm airflow-worker pytest /opt/airflow/tests/
```

### Run Specific Test Files

```bash
# Test extract module
pytest tests/test_extract.py

# Test transform module
pytest tests/test_transform.py

# Test load module
pytest tests/test_load.py

# Test configuration
pytest tests/test_config.py
```

### Coverage Report

```bash
# Generate HTML coverage report
pytest --cov=dags/utils --cov=config --cov-report=html

# View report
open htmlcov/index.html
```

### Test Statistics

- **Total Tests**: 45 passing
- **Coverage**: 93% (196 statements, 13 missed)
- **Test Types**: Unit tests with mocking
- **Frameworks**: pytest, pytest-cov, pytest-mock

## 📁 Project Structure

```
algolia_data_pipeline/
│
├── dags/                           # Airflow DAGs
│   ├── shopify_etl_dag.py         # Main ETL DAG
│   └── utils/                      # ETL utility modules
│       ├── __init__.py
│       ├── extract.py             # S3 extraction logic
│       ├── transform.py           # Data transformation logic
│       └── load.py                # PostgreSQL loading logic
│
├── config/                         # Configuration management
│   ├── __init__.py
│   └── config.py                  # Pydantic settings
│
├── tests/                          # Test suite
│   ├── __init__.py
│   ├── conftest.py                # Pytest fixtures
│   ├── test_extract.py            # Extract module tests
│   ├── test_transform.py          # Transform module tests
│   ├── test_load.py               # Load module tests
│   └── test_config.py             # Config module tests
│
├── plugins/                        # Airflow plugins (optional)
├── logs/                          # Airflow logs (generated)
│
├── docker-compose.yml             # Docker orchestration
├── Dockerfile                     # Airflow image definition
├── requirements.txt               # Python runtime dependencies
├── dev-requirements.txt           # Development tools (local only)
├── init_db.sql                   # Database initialization script
├── Makefile                      # Automation commands
│
├── .pylintrc                      # Pylint configuration (10/10 score)
├── .flake8                        # Flake8 configuration
├── .env.example                   # Example environment variables
├── .gitignore                     # Git ignore rules
├── pytest.ini                     # Pytest configuration
│
├── README.md                      # Project overview (this file)
├── QUICKSTART.md                  # Quick setup guide
├── TECHNICAL_DOCUMENTATION.md     # Technical deep dive
└── HANDLING_MISSING_DATA.md       # Missing data strategy guide
```

## 📊 Data Flow

### Pipeline Tasks

```
start → extract_data → transform_data → load_data → verify_load → end
```

### 1. Extract Phase

```python
# Downloads CSV from S3: s3://alg-data-public/YYYY-MM-DD.csv
# Example file structure:
shop_domain,application_id,search_api_key,index_prefix,created_at,updated_at
shop1.myshopify.com,APP123,key1,shopify_,2019-04-01 10:00:00,2019-04-01 10:00:00
```

### 2. Transform Phase

**Business Rules:**
- Filter out rows with empty/null `application_id`
- Add `has_specific_prefix` column:
  - `True` if `index_prefix` != "shopify_"
  - `False` if `index_prefix` == "shopify_"

**Example:**
```python
# Before transformation:
application_id | index_prefix
APP123        | shopify_
APP456        | custom_
              | shopify_      # This row will be filtered

# After transformation:
application_id | index_prefix | has_specific_prefix
APP123        | shopify_     | False
APP456        | custom_      | True
```

### 3. Load Phase

- Data is inserted into `shopify_configurations` table
- Uses upsert strategy (ON CONFLICT DO UPDATE)
- Adds `ingestion_time` timestamp
- Batch processing for efficiency (1000 rows/batch)

## 📈 Monitoring

### Airflow UI (http://localhost:8080)

- **DAGs View**: See all available DAGs
- **Graph View**: Visualize task dependencies
- **Tree View**: See historical runs
- **Gantt View**: Analyze task duration
- **Task Logs**: Detailed execution logs

### Health Checks

```bash
# Check service status
docker compose ps

# Check Airflow scheduler health
curl http://localhost:8974/health

# Check webserver health
curl http://localhost:8080/health
```

### Database Access

#### Option 1: Using Docker (Recommended)

```bash
# Connect to warehouse
docker compose exec warehouse psql -U algolia_user -d algolia_wh

# Query loaded data
SELECT COUNT(*) FROM shopify_configurations;

# Check data quality
SELECT 
    COUNT(*) as total_rows,
    COUNT(DISTINCT application_id) as unique_apps,
    SUM(CASE WHEN has_specific_prefix THEN 1 ELSE 0 END) as custom_prefix_count
FROM shopify_configurations;

# Exit
\q
```

#### Option 2: External Tools (DBeaver, pgAdmin, psql)

Connect from your Mac using these credentials:

```
Host:     localhost
Port:     5434          ← External port (mapped from internal 5432)
Database: algolia_wh
User:     algolia_user
Password: algolia_pwd
```

**From command line:**
```bash
psql -h localhost -p 5434 -U algolia_user -d algolia_wh
```

**Port Explanation:**
- **Port 5432**: Internal Docker network (used by Airflow tasks)
- **Port 5434**: External access from your Mac (mapped in docker-compose.yml)
- **Port 5433**: Airflow metadata database (if you need to inspect Airflow internals)

## 🧹 Maintenance

### Disk Usage

Check what's consuming disk space:

```bash
make disk-usage
```

### Cleaning Up

#### Clean Logs Only (Recommended)

Safe and fast - removes accumulated Airflow logs:

```bash
make clean-logs
make restart
```

**When to use:**
- Logs consuming > 100MB
- Containers running slower
- After multiple DAG runs

#### Clean Docker Resources

Removes unused Docker images, containers, and build cache:

```bash
make clean-docker
# Prompts for confirmation
```

**When to use:**
- Low disk space warnings
- After multiple rebuilds
- Monthly maintenance

#### Nuclear Option - Complete Reset

Deletes everything and starts fresh (including databases):

```bash
make clean-all
# Requires typing "yes" to confirm
# Then rebuild:
make build
make up
```

**When to use:**
- Major schema changes
- Persistent errors after updates
- Starting completely fresh

**⚠️ Warning:** This deletes ALL data including the warehouse!

### Performance Issues

If containers are slow:

1. **Check disk usage:** `make disk-usage`
2. **Clean logs:** `make clean-logs && make restart`
3. **Clean Docker:** `make clean-docker` (if needed)

## 🔧 Troubleshooting

### Common Issues

#### 1. Port Already in Use

```bash
# Error: port 8080 is already allocated
# Solution: Change port in docker-compose.yml
ports:
  - "8081:8080"  # Use 8081 instead
```

#### 2. Permission Denied Errors

```bash
# Set correct AIRFLOW_UID
echo "AIRFLOW_UID=$(id -u)" >> .env
docker compose down -v
docker compose up -d
```

#### 3. DAG Not Appearing

```bash
# Check DAG file for syntax errors
docker compose run airflow-worker python /opt/airflow/dags/shopify_etl_dag.py

# Restart scheduler
docker compose restart airflow-scheduler
```

#### 4. S3 Access Errors / Missing Files

```bash
# For public bucket (alg-data-public), credentials not needed
# If you get access denied:
# 1. Check bucket name is correct
# 2. Check file exists for the date
# 3. Verify AWS credentials if using private bucket

# For missing data files (e.g., 2019-04-03):
# See HANDLING_MISSING_DATA.md for production strategies
```

#### 5. Database Connection Errors

```bash
# Wait for database to be ready
docker compose logs warehouse | grep "database system is ready"

# Test connection
docker compose exec warehouse psql -U algolia_user -d algolia_wh -c "SELECT 1;"
```

### Viewing Detailed Logs

```bash
# Follow all logs
docker compose logs -f

# View last 100 lines
docker compose logs --tail=100

# Export logs to file
docker compose logs > pipeline_logs.txt
```

## 🚀 Production Considerations

### Scalability

1. **Horizontal Scaling**:
   ```bash
   # Scale workers
   docker compose up -d --scale airflow-worker=5
   ```

2. **Resource Limits**:
   ```yaml
   # Add to docker-compose.yml
   deploy:
     resources:
       limits:
         cpus: '2'
         memory: 4G
   ```

### Security

1. **Change Default Credentials**:
   - Update Airflow admin password
   - Use strong database passwords
   - Store secrets in secret management (e.g., AWS Secrets Manager)

2. **Network Security**:
   - Use VPC for AWS resources
   - Implement network policies
   - Enable SSL/TLS for connections

3. **Access Control**:
   - Implement RBAC in Airflow
   - Use IAM roles for AWS access
   - Audit logs regularly

### Monitoring & Alerting

1. **Set up alerts**:
   - Email notifications on failure (configured in `DEFAULT_ARGS`)
   - Slack/PagerDuty integration
   - CloudWatch metrics

2. **Metrics to monitor**:
   - DAG success/failure rate
   - Task duration
   - Data quality metrics
   - System resources (CPU, memory, disk)

### High Availability

1. **Database**:
   - Use managed PostgreSQL (e.g., AWS RDS)
   - Enable automated backups
   - Configure read replicas

2. **Airflow**:
   - Multiple scheduler instances (Airflow 2.x)
   - Multiple worker instances
   - External executor (e.g., Kubernetes)

### Data Quality

1. **Validation checks**:
   - Row count validation
   - Schema validation
   - Data freshness checks
   - Anomaly detection

2. **Data lineage**:
   - Track data transformations
   - Document data sources
   - Maintain audit logs

### Performance Optimization

1. **Batch Processing**:
   - Adjust `chunksize` in load operations
   - Parallel processing for multiple files

2. **Database Optimization**:
   - Add appropriate indexes (already in `init_db.sql`)
   - Partition large tables by date
   - Regular VACUUM and ANALYZE

3. **Caching**:
   - Use Airflow XCom for small datasets
   - External storage (S3, GCS) for large datasets

## 🛠️ Development

### Local Development Setup

```bash
# Create virtual environment
python -m venv venv
source venv/bin/activate  # or `venv\Scripts\activate` on Windows

# Install dependencies
pip install -r requirements.txt

# Run tests locally
pytest
```

### Code Quality Tools

**Important**: Code quality tools (pylint, black, flake8) run **locally on your Device**, not inside Docker. This is because these tools have dependency conflicts with Airflow's constrained environment.

```bash
# 1. Install development tools locally (one-time setup)
make install-dev
# This installs pylint, black, flake8 from dev-requirements.txt

# 2. Run linting
make lint
# Runs flake8 and pylint on your code

# 3. Format code
make format
# Runs black to auto-format code

# Or run tools directly:
black dags/ config/ tests/
flake8 dags/ config/ tests/
pylint dags/utils dags/shopify_etl_dag.py config/
```

**Why Local Execution?**
- Airflow's dependency constraints (constraints-2.11.0.txt) conflict with newer versions of code quality tools
- Separating development tools from runtime dependencies keeps the Docker image clean
- Faster execution without Docker overhead
- Easier integration with IDE linters

### Adding New Features

1. Create feature branch
2. Write tests first (TDD)
3. Implement feature
4. Ensure all tests pass
5. Update documentation
6. Submit pull request

### Code Quality Standards

- **Test Coverage**: Maintain >90% coverage
- **Type Hints**: Use type hints for all functions
- **Docstrings**: Document all public functions
- **Linting**: Pass flake8 and pylint checks (run locally with `make lint`)
- **Formatting**: Use black for code formatting (run locally with `make format`)

**Note**: See the Makefile for available commands. Code quality tools are intentionally run outside Docker to avoid dependency conflicts with Airflow.

## 📚 Additional Resources

- [Apache Airflow Documentation](https://airflow.apache.org/docs/)
- [Docker Compose Documentation](https://docs.docker.com/compose/)
- [PostgreSQL Documentation](https://www.postgresql.org/docs/)
- [boto3 S3 Documentation](https://boto3.amazonaws.com/v1/documentation/api/latest/reference/services/s3.html)
- [Pytest Documentation](https://docs.pytest.org/)


## 👥 Contributing

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -m 'Add amazing feature'`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

## 📧 Support

For questions or issues:
- Check the [Troubleshooting](#troubleshooting) section
- Review Airflow logs
- Open an issue in the repository

--------------------------------------------------------



