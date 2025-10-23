#!/bin/bash

# Script to set pipeline date variables in Airflow
# Usage: ./set_pipeline_dates.sh START_DATE END_DATE
# Example: ./set_pipeline_dates.sh 2019-04-01 2019-04-07

set -e

# Colors
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m'

# Function to validate date format
validate_date() {
    local date=$1
    if [[ ! $date =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]]; then
        echo -e "${RED}Error: Invalid date format. Use YYYY-MM-DD${NC}"
        return 1
    fi
    return 0
}

# Check arguments
if [ $# -eq 0 ]; then
    echo -e "${YELLOW}Usage: $0 START_DATE [END_DATE]${NC}"
    echo "Example: $0 2019-04-01 2019-04-07"
    echo ""
    echo "Current values:"
    docker compose exec airflow-worker airflow variables get pipeline_start_date 2>/dev/null || echo "  pipeline_start_date: Not set"
    docker compose exec airflow-worker airflow variables get pipeline_end_date 2>/dev/null || echo "  pipeline_end_date: Not set"
    exit 1
fi

START_DATE=$1
END_DATE=${2:-""}

# Validate start date
if ! validate_date "$START_DATE"; then
    exit 1
fi

# Validate end date if provided
if [ -n "$END_DATE" ]; then
    if ! validate_date "$END_DATE"; then
        exit 1
    fi
fi

echo "Setting pipeline date variables..."
echo ""

# Set start date
echo -e "${GREEN}Setting pipeline_start_date = $START_DATE${NC}"
docker compose exec -T airflow-worker airflow variables set pipeline_start_date "$START_DATE"

# Set end date if provided
if [ -n "$END_DATE" ]; then
    echo -e "${GREEN}Setting pipeline_end_date = $END_DATE${NC}"
    docker compose exec -T airflow-worker airflow variables set pipeline_end_date "$END_DATE"
fi

echo ""
echo -e "${GREEN}✓ Variables set successfully!${NC}"
echo ""
echo "Current values:"
docker compose exec -T airflow-worker airflow variables get pipeline_start_date
docker compose exec -T airflow-worker airflow variables get pipeline_end_date

echo ""
echo -e "${YELLOW}Note: You may need to refresh the Airflow UI to see changes.${NC}"

