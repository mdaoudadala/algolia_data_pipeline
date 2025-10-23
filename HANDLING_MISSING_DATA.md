# Handling Missing Data Files: Production Strategy

## Problem Statement

The S3 bucket contains Shopify configuration data from **2019-04-01 to 2019-04-07**, but the file for **2019-04-03 is missing**. This document outlines production-ready approaches for handling missing data in ETL pipelines.

---

## Table of Contents

1. [Current Behavior](#current-behavior)
2. [Approaches Overview](#approaches-overview)
3. [Recommended Solution](#recommended-solution)
4. [Implementation Examples](#implementation-examples)
5. [Monitoring & Alerting](#monitoring--alerting)
6. [Interview Discussion Points](#interview-discussion-points)

---

## Current Behavior

### What Happens Now

When the DAG runs for 2019-04-03:

```python
# In dags/utils/extract.py
extract_csv_from_s3(
    bucket_name="alg-data-public",
    file_key="updated/shopify_2019-04-03.csv"
)
```

**Result:**
1. ❌ Boto3 raises `ClientError` (NoSuchKey)
2. ❌ Task fails and marks DAG run as failed
3. 🔄 Airflow retries 2 times (5-minute delay between retries)
4. ❌ After exhausting retries: DAG run marked as **FAILED**
5. ⏸️ Subsequent dates (2019-04-04 to 2019-04-07) may not run (depending on execution mode)

**Impact:**
- Data gap in warehouse for 2019-04-03
- Manual intervention required
- Incomplete historical dataset

---

## Approaches Overview

### Comparison Matrix

| Approach | Data Completeness | Pipeline Availability | Complexity | Production Ready |
|----------|------------------|----------------------|------------|-----------------|
| **1. Fail Fast** | ⚠️ Gaps until fixed | ❌ Blocked | ⭐ Low | ✅ Financial/Critical |
| **2. Skip & Continue** | ⚠️ Permanent gaps | ✅ High | ⭐⭐ Medium | ✅ Non-critical |
| **3. Retry with Backoff** | ✅ Self-healing | ✅ Medium | ⭐⭐⭐ High | ✅ Delayed data |
| **4. Metadata Tracking** | ✅ With backfill | ✅ High | ⭐⭐⭐⭐ Very High | ✅ Enterprise |

---

## Approach 1: Fail Fast (Current)

### Description
Pipeline fails immediately when file is missing. Requires manual intervention to resolve.

### Implementation
```python
# Current implementation in extract.py
try:
    response = s3_client.get_object(Bucket=bucket_name, Key=file_key)
except ClientError as e:
    if e.response["Error"]["Code"] == "NoSuchKey":
        logger.error(f"File {file_key} not found")
        raise ValueError(f"File {file_key} does not exist") from e
    raise
```

### Pros
- ✅ **Data integrity**: No silent failures
- ✅ **Visibility**: Issues are immediately apparent
- ✅ **Audit trail**: Clear record in Airflow logs
- ✅ **Simple**: Easy to understand and maintain

### Cons
- ❌ **Availability**: Pipeline blocks on missing data
- ❌ **Manual work**: Requires human intervention
- ❌ **Cascading delays**: Can block subsequent dates

### Best For
- **Financial reporting**: Every day must be accounted for
- **Compliance data**: Regulatory requirements for completeness
- **Critical business metrics**: Where gaps are unacceptable

---

## Approach 2: Skip & Continue

### Description
Detect missing file, log a warning, skip that date, and continue processing other dates.

### Implementation
```python
from airflow.exceptions import AirflowSkipException

def extract_csv_from_s3_safe(bucket_name: str, file_key: str) -> pd.DataFrame:
    """Extract CSV with graceful handling of missing files."""
    try:
        s3_client = boto3.client('s3', config=Config(signature_version=UNSIGNED))
        
        # Check if file exists first
        try:
            s3_client.head_object(Bucket=bucket_name, Key=file_key)
        except ClientError as e:
            if e.response["Error"]["Code"] == "404":
                logger.warning(f"File {file_key} not found. Skipping this date.")
                raise AirflowSkipException(f"Data file not available for {file_key}")
            raise
        
        # File exists, proceed with extraction
        response = s3_client.get_object(Bucket=bucket_name, Key=file_key)
        file_content = response["Body"].read().decode("utf-8")
        df = pd.read_csv(StringIO(file_content))
        
        logger.info(f"Successfully extracted {len(df)} rows from {file_key}")
        return df
        
    except AirflowSkipException:
        raise  # Re-raise skip exception
    except Exception as e:
        logger.error(f"Unexpected error: {str(e)}")
        raise
```

### Task Dependency Behavior
```python
# In shopify_etl_dag.py
# When extract is skipped, downstream tasks (transform, load, verify) 
# are also automatically skipped
start >> extract >> transform >> load >> verify >> end
# If extract skips: transform, load, verify all skip too
```

### Pros
- ✅ **Resilient**: Pipeline continues processing other dates
- ✅ **Clear visibility**: Skipped tasks are marked in Airflow UI (orange/yellow)
- ✅ **No manual intervention**: Automated handling
- ✅ **Backfill friendly**: Can rerun specific dates later

### Cons
- ❌ **Data gaps**: Missing dates remain unprocessed
- ❌ **Downstream impact**: Analytics must handle missing dates
- ❌ **Less urgent**: Skipped ≠ failed (may not trigger alerts)

### Best For
- **IoT/sensor data**: Occasional gaps are acceptable
- **Social media data**: Not all dates critical
- **Exploratory analytics**: Perfect completeness not required

---

## Approach 3: Retry with Exponential Backoff

### Description
Retry file access with increasing delays. Handles late-arriving files automatically.

### Implementation
```python
from airflow.operators.python import PythonOperator
from datetime import timedelta

def extract_with_retry(**context):
    """Extract task with custom retry logic."""
    execution_date = context['execution_date']
    file_key = generate_s3_key(
        prefix="updated/",
        date=execution_date.strftime("%Y-%m-%d")
    )
    
    try:
        df = extract_csv_from_s3(
            bucket_name="alg-data-public",
            file_key=file_key
        )
        return df.to_json()  # Pass data via XCom
    except Exception as e:
        logger.error(f"Attempt failed: {str(e)}")
        raise  # Let Airflow handle retry

# In DAG definition
extract = PythonOperator(
    task_id="extract",
    python_callable=extract_with_retry,
    retries=5,  # More retries
    retry_delay=timedelta(minutes=15),  # Longer initial delay
    retry_exponential_backoff=True,  # Enable exponential backoff
    max_retry_delay=timedelta(hours=4),  # Cap at 4 hours
    execution_timeout=timedelta(hours=6),  # Overall timeout
)
```

### Retry Schedule Example
```
Attempt 1: Immediate
Attempt 2: +15 minutes
Attempt 3: +30 minutes  (exponential)
Attempt 4: +1 hour      (exponential)
Attempt 5: +2 hours     (exponential)
Attempt 6: +4 hours     (capped)
```

### Pros
- ✅ **Self-healing**: Automatically recovers if file appears
- ✅ **Handles delays**: Good for data sources with latency
- ✅ **Configurable**: Can tune retry strategy
- ✅ **Production tested**: Airflow built-in feature

### Cons
- ❌ **Resource usage**: Tasks hold worker slots during retries
- ❌ **Delayed visibility**: Don't know immediately if truly missing
- ❌ **Complex tuning**: Need to balance wait time vs. urgency

### Best For
- **APIs with rate limits**: Handles temporary failures
- **Partner data**: External sources with known delays
- **Cloud storage**: Eventual consistency scenarios

---

## Approach 4: Metadata Tracking with Backfill

### Description
Track missing dates in a metadata table and use separate backfill process to fill gaps.

### Implementation

#### Step 1: Create Metadata Table
```sql
-- Add to init_db.sql
CREATE TABLE IF NOT EXISTS data_quality_log (
    log_id SERIAL PRIMARY KEY,
    execution_date DATE NOT NULL,
    file_key VARCHAR(500) NOT NULL,
    status VARCHAR(50) NOT NULL,  -- 'success', 'missing', 'error'
    error_message TEXT,
    retry_count INTEGER DEFAULT 0,
    last_checked TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    resolved_at TIMESTAMP,
    UNIQUE(execution_date, file_key)
);

CREATE INDEX idx_dql_status ON data_quality_log(status, execution_date);
```

#### Step 2: Enhanced Extract Function
```python
def extract_with_tracking(execution_date: str, **context) -> pd.DataFrame:
    """Extract with metadata tracking."""
    from sqlalchemy import create_engine, text
    
    file_key = generate_s3_key("updated/", execution_date)
    engine = create_engine(context['var']['value']['warehouse_conn'])
    
    try:
        # Attempt extraction
        df = extract_csv_from_s3("alg-data-public", file_key)
        
        # Log success
        with engine.connect() as conn:
            conn.execute(text("""
                INSERT INTO data_quality_log 
                (execution_date, file_key, status)
                VALUES (:date, :key, 'success')
                ON CONFLICT (execution_date, file_key) 
                DO UPDATE SET 
                    status = 'success',
                    resolved_at = CURRENT_TIMESTAMP
            """), {"date": execution_date, "key": file_key})
            conn.commit()
        
        return df
        
    except ClientError as e:
        if e.response["Error"]["Code"] == "NoSuchKey":
            # Log missing file
            with engine.connect() as conn:
                conn.execute(text("""
                    INSERT INTO data_quality_log 
                    (execution_date, file_key, status, error_message)
                    VALUES (:date, :key, 'missing', :error)
                    ON CONFLICT (execution_date, file_key)
                    DO UPDATE SET 
                        retry_count = data_quality_log.retry_count + 1,
                        last_checked = CURRENT_TIMESTAMP
                """), {
                    "date": execution_date, 
                    "key": file_key,
                    "error": f"File not found: {file_key}"
                })
                conn.commit()
            
            raise AirflowSkipException(f"File {file_key} missing, logged for backfill")
        raise
```

#### Step 3: Backfill DAG
```python
from airflow import DAG
from datetime import datetime, timedelta

with DAG(
    "shopify_etl_backfill",
    description="Backfill missing data",
    schedule_interval="0 2 * * 0",  # Weekly on Sunday at 2 AM
    start_date=datetime(2019, 4, 1),
    catchup=False,
    tags=["shopify", "backfill"]
) as backfill_dag:
    
    def find_missing_dates(**context):
        """Query metadata table for missing dates."""
        from sqlalchemy import create_engine, text
        engine = create_engine(context['var']['value']['warehouse_conn'])
        
        with engine.connect() as conn:
            result = conn.execute(text("""
                SELECT execution_date, file_key
                FROM data_quality_log
                WHERE status = 'missing'
                  AND execution_date >= CURRENT_DATE - INTERVAL '30 days'
                ORDER BY execution_date
            """))
            missing_dates = [row for row in result]
        
        if not missing_dates:
            raise AirflowSkipException("No missing dates to backfill")
        
        return missing_dates
    
    def attempt_backfill(missing_dates, **context):
        """Attempt to backfill missing dates."""
        from airflow.operators.trigger_dagrun import TriggerDagRunOperator
        
        for date, file_key in missing_dates:
            logger.info(f"Attempting backfill for {date}")
            # Trigger main DAG for specific date
            # (Implementation would use TriggerDagRunOperator)
    
    find_missing = PythonOperator(
        task_id="find_missing_dates",
        python_callable=find_missing_dates
    )
    
    backfill = PythonOperator(
        task_id="attempt_backfill",
        python_callable=attempt_backfill
    )
    
    find_missing >> backfill
```

### Pros
- ✅ **Complete audit trail**: Every attempt tracked
- ✅ **Automated recovery**: Scheduled backfill attempts
- ✅ **Queryable**: Can report on data quality
- ✅ **Intelligent retry**: Only retry truly missing dates

### Cons
- ❌ **Complexity**: Requires additional infrastructure
- ❌ **Maintenance**: More moving parts
- ❌ **Schema changes**: Need metadata tables

### Best For
- **Enterprise data warehouses**: Mature data platforms
- **Compliance reporting**: Need complete audit trail
- **High-volume pipelines**: Many data sources to manage

---



---

**Document Version:** 1.0  
**Last Updated:** October 2025  

