# Quick Start Guide

Get the Algolia Shopify ETL Pipeline running in 5 minutes!

## Prerequisites Check

```bash
# Check Docker
docker --version
# Expected: Docker version 20.10.0 or higher

# Check Docker Compose
docker compose version
# Expected: Docker Compose version 2.0.0 or higher

# Check Docker is running
docker info
# Should show Docker info without errors
```

If any of these fail, install Docker Desktop from: https://www.docker.com/products/docker-desktop

## 🚀 Three Ways to Start

### Option 1: Automated Setup (Recommended)

```bash
# Make setup script executable and run
chmod +x setup.sh
./setup.sh
```

**That's it!** The script will:
- ✅ Check prerequisites
- ✅ Create necessary files and directories
- ✅ Build Docker images
- ✅ Start all services
- ✅ Verify everything is working

### Option 2: Using Makefile

```bash
# Initialize environment
make init

# Build and start
make build
make up

# Check health
make check-health
```

### Option 3: Manual Setup

```bash
# 1. Create environment file
cp .env.example .env

# 2. Build images
docker compose build

# 3. Start services
docker compose up -d

# 4. Wait for services (30-60 seconds)
docker compose ps
```

## ✅ Verify Installation

### 1. Check Service Status

```bash
docker compose ps
```

All services should show "Up" or "Up (healthy)".

### 2. Access Airflow UI

Open your browser to: **http://localhost:8080**

**Login Credentials:**
- Username: `airflow`
- Password: `airflow`

### 3. Enable the DAG

In the Airflow UI:
1. Find the DAG named `shopify_configuration_etl`
2. Toggle the switch to enable it (from ⏸ to ▶)
3. The pipeline will automatically start processing dates from 2019-04-01 to 2019-04-07

## 📊 Monitor Pipeline Execution

### View DAG Runs

In Airflow UI:
- **DAGs** → Click on `shopify_configuration_etl`
- **Graph View**: See task dependencies
- **Tree View**: See historical runs
- **Gantt View**: See task duration

### View Task Logs

1. Click on any task in the Graph View
2. Click "Log" button
3. See detailed execution logs

### Check Data in Warehouse

**Using Docker (Recommended):**
```bash
# Connect to warehouse
docker compose exec warehouse psql -U algolia_user -d algolia_wh

# Check row count
SELECT COUNT(*) FROM shopify_configurations;

# View sample data
SELECT * FROM shopify_configurations LIMIT 5;

# Check statistics
SELECT 
    COUNT(*) as total_rows,
    COUNT(DISTINCT application_id) as unique_apps,
    SUM(CASE WHEN has_specific_prefix THEN 1 ELSE 0 END) as custom_prefix_count
FROM shopify_configurations;

# Exit
\q
```

**Using External Tools (DBeaver, pgAdmin):**
```
Host:     localhost
Port:     5434       ← Use external port (not 5432)
Database: algolia_wh
User:     algolia_user
Password: algolia_pwd
```

## 🎯 Expected Results

After all DAG runs complete (approximately 5-10 minutes):

- **DAG Runs**: 7 runs (2019-04-01 to 2019-04-07)
- **Success Rate**: 100% (all green)
- **Data Loaded**: Varies based on S3 data availability

## 🛠️ Common Commands

```bash
# View logs
docker compose logs -f

# View specific service logs
docker compose logs -f airflow-scheduler
docker compose logs -f airflow-worker

# Restart services
docker compose restart

# Stop services
docker compose down

# Stop and remove all data
docker compose down -v

# Run tests
make test

# Access worker shell
docker compose exec airflow-worker bash
```

## 🔍 Troubleshooting Quick Fixes

### Port 8080 Already in Use

```bash
# Edit docker-compose.yml
# Change ports section:
ports:
  - "8081:8080"  # Use 8081 instead

# Restart
docker compose down
docker compose up -d
```

### Services Not Starting

```bash
# Clean everything and start fresh
docker compose down -v
docker system prune -a
./setup.sh
```

### Permission Errors

```bash
# Set correct permissions
echo "AIRFLOW_UID=$(id -u)" >> .env
docker compose down -v
docker compose up -d
```

### DAG Not Appearing

```bash
# Check for syntax errors
docker compose exec airflow-worker python /opt/airflow/dags/shopify_etl_dag.py

# Restart scheduler
docker compose restart airflow-scheduler
```

## 📚 Next Steps

Once the pipeline is running successfully:

1. **Explore the Code**
   - Check out `dags/shopify_etl_dag.py` for the DAG definition
   - Review `dags/utils/` for ETL logic
   - Look at `tests/` for test examples

2. **Run Tests**
   ```bash
   make test
   ```

3. **Set Up Code Quality Tools (For Development)**
   ```bash
   # One-time setup: Install linting tools locally
   make install-dev
   
   # Run linters before committing code
   make lint
   
   # Format code automatically
   make format
   ```
   
   **Note**: Code quality tools (pylint, black, flake8) run on your Mac, not in Docker, to avoid dependency conflicts with Airflow.

4. **Read Full Documentation**
   - [README.md](README.md) - Complete documentation
   - [TECHNICAL_DOCUMENTATION.md](TECHNICAL_DOCUMENTATION.md) - Technical deep dive

5. **Customize Configuration**
   - Edit `.env` file for your settings
   - Modify date range in docker-compose.yml environment variables
   - Update S3 bucket and credentials if needed

## 💡 Pro Tips

1. **Bookmark Airflow UI**: Add http://localhost:8080 to your bookmarks
2. **Use Makefile**: Commands like `make logs`, `make test` are convenient
3. **Check Health Regularly**: Use `make check-health` to verify services
4. **Read Logs**: When troubleshooting, always check logs first
5. **Test First**: Run `make test` before making changes
6. **Code Quality**: Run `make install-dev` once, then use `make lint` and `make format` before commits
7. **Clean Regularly**: Run `make disk-usage` to check space, `make clean-logs` when logs grow

## 🧹 Quick Maintenance

If containers are slow or you're running out of disk space:

```bash
# Check disk usage
make disk-usage

# Quick fix (safe, fast)
make clean-logs
make restart

# Deep clean (frees ~100GB)
make clean-docker

# Nuclear option (deletes all data!)
make clean-all
```

## 🆘 Getting Help

If you encounter issues:

1. Check [Troubleshooting](README.md#troubleshooting) section in README
2. Review logs: `docker compose logs`
3. Verify all prerequisites are met
4. Try clean restart: `docker compose down -v && ./setup.sh`
5. **Missing data files?** See [HANDLING_MISSING_DATA.md](HANDLING_MISSING_DATA.md) for strategies
6. Open an issue with:
   - Output of `docker compose ps`
   - Relevant logs
   - Steps to reproduce

## ✨ Success Criteria

Your setup is successful when:
- ✅ All services are "healthy" in `docker compose ps`
- ✅ Airflow UI is accessible at http://localhost:8080
- ✅ DAG appears in the UI and runs successfully
- ✅ Data appears in the warehouse database
- ✅ All tests pass (`make test`)

---

**Estimated Setup Time**: 5-10 minutes  
**Estimated First Run Time**: 5-10 minutes  

**Ready to dive deeper?**  
- [Full README](README.md) - Comprehensive overview
- [TECHNICAL_DOCUMENTATION.md](TECHNICAL_DOCUMENTATION.md) - Deep technical details
- [HANDLING_MISSING_DATA.md](HANDLING_MISSING_DATA.md) - Missing data strategies

