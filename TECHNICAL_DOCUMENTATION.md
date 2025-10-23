# Algolia Shopify ETL Pipeline - Technical Documentation

> **Production-Ready ETL Pipeline for Shopify Configuration Data**  
> Airflow 2.11.0 | Python 3.11 | PostgreSQL | Docker

---

## Table of Contents

1. [Architecture Overview](#architecture-overview)
2. [ETL Pipeline Flow](#etl-pipeline-flow)
3. [Technical Implementation](#technical-implementation)
4. [Data Schema](#data-schema)
5. [Configuration & Variables](#configuration--variables)
6. [Development Tools Setup](#development-tools-setup)
7. [Testing Strategy](#testing-strategy)
8. [Production Deployment](#production-deployment)
9. [Performance & Scalability](#performance--scalability)

---

## Architecture Overview

### System Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                        Docker Environment                        │
│                                                                   │
│  ┌──────────────────────────────────────────────────────────┐   │
│  │                    Apache Airflow                         │   │
│  │                                                            │   │
│  │  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌─────────┐  │   │
│  │  │Webserver │  │Scheduler │  │  Worker  │  │Triggerer│  │   │
│  │  │  :8080   │  │          │  │  (ETL)   │  │         │  │   │
│  │  └────┬─────┘  └────┬─────┘  └────┬─────┘  └────┬────┘  │   │
│  │       │             │             │             │         │   │
│  └───────┼─────────────┼─────────────┼─────────────┼─────────┘   │
│          │             │             │             │             │
│          └─────────────┴──────┬──────┴─────────────┘             │
│                               │                                   │
│  ┌────────────────────────────┼──────────────────────────┐       │
│  │         Metadata DB         │    Message Broker        │       │
│  │  ┌──────────────┐      ┌───▼──────┐                   │       │
│  │  │  PostgreSQL  │      │  Redis   │                   │       │
│  │  │   :5432      │      │  :6379   │                   │       │
│  │  └──────────────┘      └──────────┘                   │       │
│  └──────────────────────────────────────────────────────┘       │
│                                                                   │
│  ┌──────────────────────────────────────────────────────┐       │
│  │              Data Warehouse                           │       │
│  │  ┌──────────────────────────────────────────┐        │       │
│  │  │         PostgreSQL (warehouse)            │        │       │
│  │  │              :5432                        │        │       │
│  │  │                                           │        │       │
│  │  │  Table: shopify_configurations            │        │       │
│  │  │  - 22 columns from CSV                    │        │       │
│  │  │  - Computed: has_specific_prefix          │        │       │
│  │  │  - Audit: ingestion_time                  │        │       │
│  │  └──────────────────────────────────────────┘        │       │
│  └──────────────────────────────────────────────────────┘       │
│                          ▲                                        │
│                          │                                        │
└──────────────────────────┼────────────────────────────────────────┘
                           │
                      ETL Pipeline
                           │
                    ┌──────▼──────┐
                    │   AWS S3    │
                    │ alg-data-   │
                    │   public    │
                    └─────────────┘
```

### Key Components

| Component | Technology | Purpose |
|-----------|-----------|---------|
| **Orchestration** | Apache Airflow 2.11.0 | Workflow management, scheduling |
| **Executor** | CeleryExecutor | Distributed task execution |
| **Message Broker** | Redis 7 | Task queue for Celery |
| **Metadata DB** | PostgreSQL 14 | Airflow state management |
| **Data Warehouse** | PostgreSQL 14 | Storage for processed data |
| **Data Source** | AWS S3 (public) | Raw CSV files |
| **Container** | Docker + Compose | Isolation and orchestration |

### Technology Choices & Rationale

**Why Airflow with CeleryExecutor?**
- ✅ Proven for production ETL workloads
- ✅ Horizontal scalability (add more workers)
- ✅ Rich monitoring and retry mechanisms
- ✅ Native support for scheduling and backfilling

**Why PostgreSQL for Warehouse?**
- ✅ ACID compliance for data integrity
- ✅ Excellent performance for analytical queries
- ✅ Built-in indexing and constraint support
- ✅ Easy backup and replication

**Why Docker Compose?**
- ✅ Reproducible environment
- ✅ One-command deployment
- ✅ Easy transition to Kubernetes
- ✅ Isolated dependencies

---

## ETL Pipeline Flow

### Task Dependency Graph

```
┌─────────┐
│  Start  │
└────┬────┘
     │
     ▼
┌──────────────┐
│ extract_data │             ◄── Downloads CSV from S3
│              │                 Handles anonymous access
└──────┬───────┘                 Error handling built-in
       │
       ▼
┌────────────────┐
│ transform_data │           ◄── Filters null application_id
│                │               Adds has_specific_prefix
└───────┬────────┘               Data validation
        │
        ▼
┌───────────┐
│ load_data │                ◄── Batch insert (1000 rows/batch)
│           │                   Upsert strategy (idempotent)
└─────┬─────┘                   Transaction safety
      │
      ▼
┌──────────────┐
│ verify_load  │             ◄── Post-load verification
│              │                 Row count validation
└──────┬───────┘                 Data quality checks
       │
       ▼
┌──────────┐
│   End    │
└──────────┘
```

### Data Flow Details

#### 1. Extract Phase

**Input**: `s3://alg-data-public/YYYY-MM-DD.csv`

**Process**:
```python
def extract_csv_from_s3(bucket_name, file_key):
    # Anonymous S3 client for public bucket
    s3_client = boto3.client('s3', config=Config(signature_version=UNSIGNED))
    
    # Download and parse CSV
    obj = s3_client.get_object(Bucket=bucket_name, Key=file_key)
    df = pd.read_csv(StringIO(obj['Body'].read().decode('utf-8')))
    
    return df
```

**Output**: pandas DataFrame with all 22 columns

**Error Handling**: If the S3 file doesn't exist, the task will fail with a clear error message indicating the missing file.

#### 2. Transform Phase

**Business Rules**:

| Rule | Implementation | Reason |
|------|---------------|---------|
| Filter nulls | `df[df['application_id'].notna()]` | Data quality requirement |
| Add computed column | `has_specific_prefix = (index_prefix != 'shopify_')` | Business logic |
| Validation | Check required columns exist | Prevent downstream errors |

**Example**:
```
Input:  1,208 rows → Output: ~1,144 rows (64 rows filtered)
```

#### 3. Load Phase

**Strategy**: Upsert (INSERT ... ON CONFLICT DO UPDATE)

```sql
INSERT INTO shopify_configurations (...)
VALUES (...)
ON CONFLICT (shop_domain, application_id, id)
DO UPDATE SET ...
```

**Features**:
- Idempotent (safe to re-run)
- Batch processing (1000 rows/batch)
- Automatic timestamps
- Transaction safety

---

## Technical Implementation

### Project Structure

```
algolia_data_pipeline/
├── dags/
│   ├── shopify_etl_dag.py        # Main DAG (379 lines)
│   └── utils/
│       ├── extract.py            # S3 extraction logic
│       ├── transform.py          # Data transformation
│       └── load.py               # PostgreSQL loading
├── config/
│   └── config.py                 # Pydantic settings
├── tests/                        # 50+ unit tests
│   ├── test_extract.py
│   ├── test_transform.py
│   ├── test_load.py
│   └── test_config.py
├── docker-compose.yml            # Multi-service orchestration
├── Dockerfile                    # Custom Airflow image
├── init_db.sql                   # Database schema
├── requirements.txt              # Python runtime dependencies
├── dev-requirements.txt          # Dev tools (pylint, black, flake8)
└── Makefile                      # Automation commands
```

### Code Quality Features

✅ **Type Hints**: Full type annotations  
✅ **Error Handling**: Comprehensive exception handling  
✅ **Logging**: Structured logging at all levels  
✅ **Testing**: 93%+ code coverage  
✅ **Documentation**: Inline docstrings  
✅ **Idempotency**: Safe to retry/rerun  
✅ **Code Quality Tools**: Linting and formatting (local execution)

**Note on Code Quality Tools**: Tools like `pylint`, `black`, and `flake8` are intentionally run **locally on your development machine** rather than inside Docker. This is because these tools have dependency conflicts with Airflow's strict constraint requirements. See `dev-requirements.txt` and the Makefile for local tool execution.

### Key Design Patterns

**1. Configuration Management** (Pydantic)
```python
class DatabaseConfig(BaseSettings):
    host: str = Field(env="ALGOLIA_WAREHOUSE_HOST")
    port: int = Field(env="ALGOLIA_WAREHOUSE_PORT")
    database: str = Field(env="ALGOLIA_WAREHOUSE_DB")
```

**2. Dependency Injection**
```python
def load_to_warehouse(df, connection_string, table_name):
    # Function receives dependencies, not hardcoded
```

**3. XCom for Inter-Task Communication**
```python
# Extract task
return df.to_json(orient='split')

# Transform task
df = pd.read_json(ti.xcom_pull(task_ids='extract_data'))
```

---

## Data Schema

### S3 CSV Structure (22 Columns)

The schema was **discovered from the S3 data**:

| Column | Type | Nullable | Description |
|--------|------|----------|-------------|
| `id` | VARCHAR(255) | No | Unique shop identifier |
| `shop_domain` | VARCHAR(255) | No | Shopify domain |
| `application_id` | VARCHAR(255) | No | Algolia app ID (filtered if null) |
| `autocomplete_enabled` | BOOLEAN | Yes | Feature flag |
| `user_created_at_least_one_qr` | BOOLEAN | Yes | User activity |
| `nbr_merchandised_queries` | INTEGER | Yes | Count metric |
| `nbrs_pinned_items` | VARCHAR(100) | Yes | Count metric |
| `showing_logo` | BOOLEAN | Yes | UI setting |
| `has_changed_sort_orders` | BOOLEAN | Yes | Config flag |
| `analytics_enabled` | BOOLEAN | Yes | Feature flag |
| `use_metafields` | BOOLEAN | Yes | Feature flag |
| `nbr_metafields` | NUMERIC | Yes | Count metric |
| `use_default_colors` | BOOLEAN | Yes | UI setting |
| `show_products` | BOOLEAN | Yes | Display setting |
| `instant_search_enabled` | BOOLEAN | Yes | Feature flag |
| `instant_search_enabled_on_collection` | BOOLEAN | Yes | Feature flag |
| `only_using_faceting_on_collection` | BOOLEAN | Yes | Config flag |
| `use_merchandising_for_collection` | BOOLEAN | Yes | Feature flag |
| `index_prefix` | VARCHAR(255) | Yes | **Used for has_specific_prefix** |
| `indexing_paused` | BOOLEAN | Yes | Status flag |
| `install_channel` | VARCHAR(100) | Yes | Installation source |
| `export_date` | VARCHAR(50) | Yes | Export timestamp |

### Computed Columns

| Column | Type | Computed From | Logic |
|--------|------|---------------|-------|
| `has_specific_prefix` | BOOLEAN NOT NULL | `index_prefix` | `index_prefix != 'shopify_'` |
| `ingestion_time` | TIMESTAMP | System | `CURRENT_TIMESTAMP` |

### Database Indexes (Performance)

```sql
-- Single column indexes
CREATE INDEX idx_application_id ON shopify_configurations(application_id);
CREATE INDEX idx_shop_domain ON shopify_configurations(shop_domain);
CREATE INDEX idx_export_date ON shopify_configurations(export_date);

-- Composite indexes for common queries
CREATE INDEX idx_app_prefix ON shopify_configurations(application_id, has_specific_prefix);
CREATE INDEX idx_shop_instant_search ON shopify_configurations(shop_domain, instant_search_enabled);
```

### Unique Constraint

```sql
CONSTRAINT unique_shop_config UNIQUE (shop_domain, application_id, id)
```

Ensures no duplicate shop configurations.

---

## Configuration & Variables

### Airflow Variables (Configurable Date Range)

The pipeline supports configurable start and end dates via Airflow Variables:

**Setting Variables**:

```bash
# Via CLI
docker compose exec airflow-worker airflow variables set pipeline_start_date "2019-04-01"
docker compose exec airflow-worker airflow variables set pipeline_end_date "2019-04-07"

# Via Airflow UI
Admin → Variables → Create
Key: pipeline_start_date, Value: 2019-04-01
Key: pipeline_end_date, Value: 2019-04-07

# Via Python (programmatic)
from airflow.models import Variable
Variable.set("pipeline_start_date", "2019-04-01")
```

**DAG Implementation**:

```python
def get_date_from_variable(var_name: str, default_date: str) -> datetime:
    """Get date from Airflow Variable with fallback to default."""
    try:
        date_str = Variable.get(var_name, default_var=default_date)
        return datetime.strptime(date_str, '%Y-%m-%d')
    except Exception as e:
        logger.warning(f"Using default date: {default_date}")
        return datetime.strptime(default_date, '%Y-%m-%d')

# Use in DAG
start_date = get_date_from_variable('pipeline_start_date', '2019-04-01')
end_date = get_date_from_variable('pipeline_end_date', '2019-04-07')
```

**Benefits**:
- Change date range without code changes
- Different environments can have different ranges
- Easy backfilling configuration

### Environment Variables

```bash
# S3 Configuration
S3_BUCKET_NAME=alg-data-public
AWS_DEFAULT_REGION=us-east-1

# Warehouse Configuration
ALGOLIA_WAREHOUSE_HOST=warehouse
ALGOLIA_WAREHOUSE_PORT=5432          # Internal Docker port
ALGOLIA_WAREHOUSE_DB=algolia_wh
ALGOLIA_WAREHOUSE_USER=algolia_user
ALGOLIA_WAREHOUSE_PASSWORD=algolia_pwd
```

### Database Ports (Important!)

Understanding Docker port mapping is crucial:

| Port | Context | Usage |
|------|---------|-------|
| **5432** | Internal (Docker network) | Used by Airflow tasks, config files, Python code |
| **5434** | External (Host machine) | Used by DBeaver, pgAdmin, `psql` from Mac |
| **5433** | External (Host machine) | Airflow metadata DB (for inspecting Airflow internals) |

**Why Port 5432 in Code?**
- Airflow containers communicate via Docker's internal network
- They use service names like `warehouse:5432`
- This is defined in environment variables and used throughout the codebase

**Connecting from External Tools:**
```bash
# From your Mac terminal
psql -h localhost -p 5434 -U algolia_user -d algolia_wh

# DBeaver/pgAdmin connection
Host:     localhost
Port:     5434
Database: algolia_wh
User:     algolia_user
Password: algolia_pwd
```

**Port Mapping in docker-compose.yml:**
```yaml
warehouse:
  ports:
    - "5434:5432"  # External:Internal
```

---

## Development Tools Setup

### Code Quality Tools (Local Execution)

**Important Architectural Decision**: Code quality tools (`pylint`, `black`, `flake8`) are executed **locally on your development machine**, not inside Docker containers.

#### Why This Approach?

**The Problem**:
- Airflow 2.11.0 uses strict dependency constraints (`constraints-2.11.0.txt`)
- Code quality tools require different dependency versions than Airflow
- Example conflict: `pylint 3.x` needs `dill>=0.3.6`, but Airflow constraints require `dill==0.3.1.1`
- Installing both in the same environment causes `ResolutionImpossible` errors

**The Solution**:
```
┌─────────────────────────────────────┐
│   Docker Environment (Production)   │
│   - Airflow 2.11.0                  │
│   - Runtime dependencies only       │
│   - requirements.txt                │
│   - Clean, minimal image            │
└─────────────────────────────────────┘

┌─────────────────────────────────────┐
│   Local Development Machine         │
│   - pylint, black, flake8           │
│   - dev-requirements.txt            │
│   - IDE integration                 │
│   - Fast execution                  │
└─────────────────────────────────────┘
```

#### Setup and Usage

**One-Time Setup**:
```bash
# Install development tools locally
make install-dev

# This installs from dev-requirements.txt:
# - pylint>=2.17.7
# - black>=25.1.0
# - flake8>=6.1.0
# - mypy
```

**Daily Usage**:
```bash
# Run all linters
make lint

# Format code
make format

# Or run tools directly:
flake8 dags/ config/ tests/
pylint dags/utils dags/shopify_etl_dag.py config/
black dags/ config/ tests/
```

#### Benefits

✅ **No Dependency Conflicts**: Development tools don't interfere with Airflow constraints  
✅ **Faster Execution**: No Docker overhead for linting  
✅ **IDE Integration**: Tools can be used by VSCode, PyCharm, etc.  
✅ **Clean Docker Image**: Only production dependencies in containers  
✅ **Standard Practice**: Common pattern in production-grade projects  
✅ **Configured for Quality**: `.pylintrc` achieves 10/10 score, `.flake8` configured with reasonable limits  

#### Files Overview

| File | Purpose | Executed In |
|------|---------|-------------|
| `requirements.txt` | Runtime dependencies (pandas, boto3, etc.) | Docker container |
| `dev-requirements.txt` | Dev tools (pylint, black, flake8) | Local machine |
| `.pylintrc` | Pylint configuration (10/10 score achieved) | Local machine |
| `.flake8` | Flake8 configuration (0 warnings) | Local machine |
| `Makefile` | Automation commands | Both |

---

## Testing Strategy

### Test Coverage

```
tests/
├── test_extract.py      # S3 extraction logic
├── test_transform.py    # Data transformation rules
├── test_load.py         # Database loading
└── test_config.py       # Configuration validation
```

### Testing Approach

**1. Unit Tests** (Isolated functionality)
```python
def test_transform_filters_empty_application_id():
    df = pd.DataFrame({'application_id': ['APP1', None, 'APP2']})
    result = transform_data(df)
    assert len(result) == 2  # Null filtered out
```

**2. Integration Tests** (Component interaction)
```python
def test_full_etl_pipeline(mock_s3, test_db):
    # Extract → Transform → Load
    df = extract_csv_from_s3('bucket', 'file.csv')
    transformed = transform_data(df)
    rows = load_to_warehouse(transformed, connection_string)
    assert rows == len(transformed)
```

**3. Mocking External Services**
```python
from moto import mock_s3  # Mock AWS S3
from unittest.mock import patch

@mock_s3
def test_extract_from_s3():
    # Test without real S3 access
```

### Running Tests

```bash
# All tests
docker compose exec airflow-worker pytest tests/ -v

# With coverage
docker compose exec airflow-worker pytest tests/ --cov=dags --cov-report=html

# Specific test file
docker compose exec airflow-worker pytest tests/test_transform.py -v
```

### CI/CD Integration

Tests can be integrated into CI/CD:
```yaml
# GitHub Actions example
- name: Run tests
  run: |
    docker compose exec -T airflow-worker pytest tests/ --cov
```

---

## Production Deployment

### Handling Missing Data

**Challenge**: S3 source files may be missing for certain dates (e.g., 2019-04-03 is missing).

**Production Strategies**:
- **Fail Fast** (current): Pipeline fails immediately, ensures data completeness
- **Skip & Continue**: Log missing files and continue processing other dates
- **Retry with Backoff**: Wait for late-arriving files with exponential retry
- **Metadata Tracking**: Track missing dates for automated backfill

**📘 See `HANDLING_MISSING_DATA.md`** for comprehensive strategies, implementation examples and monitoring approaches.

---

### Option 1: AWS MWAA (Recommended for AWS)

**Managed Workflows for Apache Airflow**

```
Advantages:
✅ Fully managed (no infrastructure to maintain)
✅ Auto-scaling based on load
✅ Built-in monitoring and logging
✅ AWS IAM integration for security
✅ VPC isolation

Migration Steps:
1. Upload DAGs to S3 bucket
2. Configure MWAA environment
3. Set environment variables
4. Connect to RDS for warehouse
```

### Option 2: Kubernetes

**For multi-cloud or on-premise**

```yaml
# Using Helm chart
helm repo add apache-airflow https://airflow.apache.org
helm install airflow apache-airflow/airflow \
  --set executor=CeleryExecutor \
  --set postgresql.enabled=true \
  --set redis.enabled=true
```

**Advantages**:
- Container orchestration
- Horizontal scaling
- Self-healing
- Platform agnostic

### Option 3: Docker Compose (Current)

**Good for**:
- Development
- Small-scale production
- Single-server deployments

**Not recommended for**:
- High availability requirements
- Multi-region deployments
- Large-scale data processing

### Production Checklist

- [ ] External secrets management (AWS Secrets Manager, Vault)
- [ ] Database backups and replication
- [ ] Monitoring (Prometheus, CloudWatch)
- [ ] Alerting (PagerDuty, email)
- [ ] Log aggregation (ELK, CloudWatch Logs)
- [ ] CI/CD pipeline
- [ ] Infrastructure as Code (Terraform, CloudFormation)
- [ ] Disaster recovery plan

---

## Performance & Scalability

### Current Performance

| Metric | Value | Configuration |
|--------|-------|---------------|
| Throughput | ~1,200 rows/day | Single worker |
| Batch size | 1,000 rows | Configurable |
| Memory usage | ~500 MB/task | Pandas DataFrame |
| Execution time | ~30 seconds/day | S3 → PostgreSQL |

### Scaling Options

**Vertical Scaling** (Increase resources)
```yaml
# docker-compose.yml
services:
  airflow-worker:
    deploy:
      resources:
        limits:
          cpus: '4'
          memory: 8G
```

**Horizontal Scaling** (Add workers)
```bash
docker compose up -d --scale airflow-worker=3
```

**Database Optimization**
```sql
-- Partition large tables by date
CREATE TABLE shopify_configurations_2019 PARTITION OF shopify_configurations
FOR VALUES FROM ('2019-01-01') TO ('2020-01-01');

-- Analyze for query optimization
ANALYZE shopify_configurations;
```

**Airflow Configuration**
```python
# Increase parallelism
AIRFLOW__CORE__PARALLELISM=32
AIRFLOW__CORE__MAX_ACTIVE_TASKS_PER_DAG=16
AIRFLOW__CELERY__WORKER_CONCURRENCY=4
```

### Monitoring

**Key Metrics to Track**:
- DAG success/failure rate
- Task execution duration
- Database connection pool usage
- Worker CPU/memory utilization
- S3 API call latency

**Tools**:
- Airflow UI (built-in metrics)
- Flower (Celery monitoring) - http://localhost:5555
- PostgreSQL pg_stat_statements
- Custom alerting via Airflow callbacks

---

## Quick Commands Reference

```bash
# Start pipeline
docker compose up -d

# Trigger DAG
docker compose exec airflow-worker airflow dags trigger shopify_configuration_etl

# Check status
docker compose exec airflow-worker airflow dags list-runs -d shopify_configuration_etl

# View logs
docker compose logs -f airflow-worker

# Run tests
docker compose exec airflow-worker pytest tests/ -v

# Code quality (run locally, not in Docker)
make install-dev  # One-time: Install linting tools
make lint         # Run pylint and flake8
make format       # Run black formatter

# Access Airflow UI
open http://localhost:8080
# Login: airflow / airflow

# Database query
docker compose exec warehouse psql -U algolia_user -d algolia_wh -c "
SELECT 
    COUNT(*) as total_rows,
    COUNT(DISTINCT shop_domain) as unique_shops,
    has_specific_prefix,
    COUNT(*) as count
FROM shopify_configurations
GROUP BY has_specific_prefix;
"

# Maintenance Commands
make disk-usage     # Check disk usage
make clean-logs     # Clean Airflow logs (safe)
make clean-docker   # Clean Docker resources (with confirmation)
make clean-all      # Nuclear option: delete everything (requires "yes")

# Stop services
docker compose down
```

---

**Version**: 1.0  
**Last Updated**: October 2025  
**Airflow Version**: 2.11.0  
**Python Version**: 3.11

