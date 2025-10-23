#!/bin/bash

# Algolia Data Pipeline Setup Script
# This script sets up the environment and starts the pipeline

set -e

echo "========================================="
echo "Algolia Shopify ETL Pipeline Setup"
echo "========================================="
echo ""

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Function to print colored output
print_status() {
    echo -e "${GREEN}✓${NC} $1"
}

print_error() {
    echo -e "${RED}✗${NC} $1"
}

print_warning() {
    echo -e "${YELLOW}⚠${NC} $1"
}

# Check prerequisites
echo "Checking prerequisites..."

# Check Docker
if ! command -v docker &> /dev/null; then
    print_error "Docker is not installed. Please install Docker first."
    exit 1
fi
print_status "Docker is installed"

# Check Docker Compose
if ! command -v docker compose &> /dev/null; then
    print_error "Docker Compose is not installed. Please install Docker Compose first."
    exit 1
fi
print_status "Docker Compose is installed"

# Check if Docker daemon is running
if ! docker info &> /dev/null; then
    print_error "Docker daemon is not running. Please start Docker first."
    exit 1
fi
print_status "Docker daemon is running"

echo ""
echo "Setting up environment..."

# .env file is optional (all config is in docker-compose.yml)
if [ -f .env ]; then
    print_status ".env file found"
else
    print_status ".env file not needed (using docker-compose.yml defaults)"
fi

# Create necessary directories
echo "Creating directories..."
mkdir -p logs dags/utils plugins tests config
print_status "Directories created"

# Set AIRFLOW_UID (optional, defaults to 50000 in docker-compose.yml)
if [ -f .env ] && ! grep -q "AIRFLOW_UID" .env; then
    echo "AIRFLOW_UID=$(id -u)" >> .env
    print_status "Set AIRFLOW_UID in .env"
fi

echo ""
echo "Building Docker images..."
docker compose build
print_status "Docker images built successfully"

echo ""
echo "Starting services..."
docker compose up -d

echo ""
echo "Waiting for services to be healthy (this may take 30-60 seconds)..."
sleep 10

# Wait for services to be healthy
MAX_TRIES=30
COUNTER=0
while [ $COUNTER -lt $MAX_TRIES ]; do
    if docker compose ps | grep -q "unhealthy"; then
        echo -n "."
        sleep 2
        COUNTER=$((COUNTER+1))
    else
        break
    fi
done

echo ""

# Check service status
echo ""
echo "Service Status:"
docker compose ps

echo ""
echo "========================================="
echo "Setup Complete!"
echo "========================================="
echo ""
echo "Next steps:"
echo "  1. Access Airflow UI: http://localhost:8080"
echo "     Username: airflow"
echo "     Password: airflow"
echo ""
echo "  2. Enable the DAG 'shopify_configuration_etl' in the UI"
echo ""
echo "  3. The pipeline will automatically process dates from 2019-04-01 to 2019-04-07"
echo ""
echo "Useful commands:"
echo "  - View logs: docker compose logs -f"
echo "  - Stop services: docker compose down"
echo "  - Run tests: docker compose run --rm airflow-worker pytest /opt/airflow/tests/"
echo "  - Access warehouse: docker compose exec warehouse psql -U algolia_user -d warehouse"
echo ""
echo "For more information, see README.md"
echo ""

# Check if webserver is accessible
echo "Checking if Airflow webserver is accessible..."
sleep 5
if curl -s http://localhost:8080/health > /dev/null 2>&1; then
    print_status "Airflow webserver is accessible at http://localhost:8080"
else
    print_warning "Airflow webserver is starting up. Please wait a moment and try accessing http://localhost:8080"
fi

echo ""
print_status "Setup completed successfully! 🎉"

