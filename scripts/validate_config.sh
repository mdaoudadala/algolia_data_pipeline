#!/bin/bash

# Configuration Validation Script
# Validates that all required configuration is present and correct

set -e

echo "========================================="
echo "Configuration Validation"
echo "========================================="
echo ""

# Colors
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

ERRORS=0

# Function to check environment variable
check_env_var() {
    local var_name=$1
    local required=$2
    
    if [ -z "${!var_name}" ]; then
        if [ "$required" = "true" ]; then
            echo -e "${RED}✗${NC} $var_name is not set (REQUIRED)"
            ERRORS=$((ERRORS + 1))
        else
            echo -e "${YELLOW}⚠${NC} $var_name is not set (optional)"
        fi
    else
        echo -e "${GREEN}✓${NC} $var_name is set"
    fi
}

echo "Checking Airflow configuration..."
check_env_var "AIRFLOW_UID" "false"
check_env_var "_AIRFLOW_WWW_USER_USERNAME" "false"
check_env_var "_AIRFLOW_WWW_USER_PASSWORD" "false"

echo ""
echo "Checking Warehouse configuration..."
check_env_var "ALGOLIA_WAREHOUSE_HOST" "false"
check_env_var "ALGOLIA_WAREHOUSE_PORT" "false"
check_env_var "ALGOLIA_WAREHOUSE_DB" "false"
check_env_var "ALGOLIA_WAREHOUSE_USER" "false"
check_env_var "ALGOLIA_WAREHOUSE_PASSWORD" "false"

echo ""
echo "Checking AWS/S3 configuration..."
check_env_var "S3_BUCKET_NAME" "false"
check_env_var "AWS_DEFAULT_REGION" "false"

echo ""
echo "Checking file structure..."

# Check required files
FILES=(
    "docker-compose.yml"
    "Dockerfile"
    "requirements.txt"
    "init_db.sql"
    "dags/shopify_etl_dag.py"
)

for file in "${FILES[@]}"; do
    if [ -f "$file" ]; then
        echo -e "${GREEN}✓${NC} $file exists"
    else
        echo -e "${RED}✗${NC} $file is missing"
        ERRORS=$((ERRORS + 1))
    fi
done

echo ""
echo "Checking directories..."

DIRS=(
    "dags"
    "dags/utils"
    "config"
    "tests"
    "logs"
)

for dir in "${DIRS[@]}"; do
    if [ -d "$dir" ]; then
        echo -e "${GREEN}✓${NC} $dir/ exists"
    else
        echo -e "${YELLOW}⚠${NC} $dir/ is missing (will be created)"
        mkdir -p "$dir"
    fi
done

echo ""
echo "========================================="

if [ $ERRORS -eq 0 ]; then
    echo -e "${GREEN}✓ Configuration validation passed!${NC}"
    exit 0
else
    echo -e "${RED}✗ Configuration validation failed with $ERRORS error(s)${NC}"
    exit 1
fi

