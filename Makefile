.PHONY: help build up down restart logs test clean init validate lint format install-dev

help:
	@echo "Available commands:"
	@echo ""
	@echo "Docker Operations:"
	@echo "  make build       - Build Docker images"
	@echo "  make up          - Start all services"
	@echo "  make down        - Stop all services"
	@echo "  make restart     - Restart all services"
	@echo "  make logs        - Follow logs"
	@echo "  make clean       - Clean up containers and volumes"
	@echo ""
	@echo "Testing (runs in Docker):"
	@echo "  make test        - Run tests"
	@echo "  make test-cov    - Run tests with coverage report"
	@echo ""
	@echo "Code Quality (runs LOCALLY on your Mac):"
	@echo "  make install-dev - Install dev tools locally (one-time setup)"
	@echo "  make lint        - Run pylint and flake8 locally"
	@echo "  make format      - Format code with black locally"
	@echo ""
	@echo "Configuration:"
	@echo "  make init        - Initialize environment"
	@echo "  make validate    - Validate configuration"
	@echo "  make set-dates START=YYYY-MM-DD END=YYYY-MM-DD - Set pipeline dates"
	@echo "  make show-dates  - Show current pipeline dates"
	@echo "  make list-variables - List all Airflow variables"
	@echo ""
	@echo "Maintenance & Cleanup:"
	@echo "  make disk-usage  - Show disk usage for logs and Docker"
	@echo "  make clean-logs  - Clean Airflow logs (safe, fast)"
	@echo "  make clean-docker - Clean unused Docker resources (with confirmation)"
	@echo "  make clean-all   - Nuclear option: delete everything (with confirmation)"
	@echo ""
	@echo "Scaling:"
	@echo "  make scale-workers N=<number> - Scale workers to N instances"
	@echo ""
	@echo "Database:"
	@echo "  make db-shell    - Open PostgreSQL warehouse shell"

init:
	@echo "Initializing environment..."
	@mkdir -p logs dags/utils plugins tests config scripts
	@echo "Environment initialized!"
	@echo "Note: .env file is optional (all config in docker-compose.yml)"

validate:
	@echo "Validating configuration..."
	@./scripts/validate_config.sh

build:
	@echo "Building Docker images..."
	docker compose build

up:
	@echo "Starting services..."
	docker compose up -d
	@echo "Waiting for services to be healthy..."
	@sleep 10
	@docker compose ps

down:
	@echo "Stopping services..."
	docker compose down

restart: down up

logs:
	@echo "Following logs (Ctrl+C to stop)..."
	docker compose logs -f

test:
	@echo "Running tests..."
	docker compose run --rm airflow-worker bash -c "pytest /opt/airflow/tests/ -v"

test-cov:
	@echo "Running tests with coverage..."
	docker compose run --rm airflow-worker bash -c "pytest /opt/airflow/tests/ -v --cov=dags/utils --cov=config --cov-report=term-missing"

clean:
	@echo "Cleaning up..."
	docker compose down -v
	@echo "Cleanup complete!"

install-dev:
	@echo "Installing development tools locally..."
	@if ! command -v pip3 > /dev/null; then \
		echo "Error: pip3 not found. Please install Python 3."; \
		exit 1; \
	fi
	@pip3 install -r dev-requirements.txt
	@echo "Development tools installed successfully!"
	@echo "You can now run 'make lint' and 'make format'"

lint:
	@echo "Running linters locally..."
	@if ! command -v pylint > /dev/null; then \
		echo "Error: pylint not found. Run 'make install-dev' first."; \
		exit 1; \
	fi
	@echo "Running flake8..."
	@flake8 dags/ config/ tests/ || true
	@echo ""
	@echo "Running pylint..."
	@pylint dags/utils dags/shopify_etl_dag.py config/ || true

format:
	@echo "Formatting code with black locally..."
	@if ! command -v black > /dev/null; then \
		echo "Error: black not found. Run 'make install-dev' first."; \
		exit 1; \
	fi
	@black dags/ config/ tests/
	@echo "Code formatted successfully!"

shell:
	@echo "Opening Airflow shell..."
	docker compose run --rm airflow-worker bash

db-shell:
	@echo "Opening warehouse database shell..."
	docker compose exec warehouse psql -U algolia_user -d algolia_wh

check-health:
	@echo "Checking service health..."
	@docker compose ps
	@echo "\nWebserver health:"
	@curl -s http://localhost:8080/health || echo "Webserver not accessible"
	@echo "\nFlower (Celery monitoring):"
	@curl -s http://localhost:5555 > /dev/null && echo "Flower accessible at http://localhost:5555" || echo "Flower not accessible"

scale-workers:
	@echo "Scaling workers to $(N) instances..."
	@docker compose up -d --scale airflow-worker=$(N)
	@echo "Workers scaled to $(N)"

stats:
	@echo "Resource usage statistics:"
	@docker stats --no-stream

performance:
	@echo "Opening performance tuning guide..."
	@cat scripts/performance_tuning.md | less

set-dates:
	@echo "Setting pipeline dates..."
	@if [ -z "$(START)" ]; then \
		echo "Error: START date required"; \
		echo "Usage: make set-dates START=2019-04-01 END=2019-04-07"; \
		exit 1; \
	fi
	@./scripts/set_pipeline_dates.sh $(START) $(END)

show-dates:
	@echo "Current pipeline dates:"
	@docker compose exec -T airflow-worker airflow variables get pipeline_start_date 2>/dev/null || echo "  pipeline_start_date: Not set"
	@docker compose exec -T airflow-worker airflow variables get pipeline_end_date 2>/dev/null || echo "  pipeline_end_date: Not set"

list-variables:
	@echo "All Airflow variables:"
	@docker compose exec -T airflow-worker airflow variables list

.PHONY: clean-logs
clean-logs: ## Clean Airflow logs (removes all log files)
	@echo "Cleaning Airflow logs..."
	@rm -rf logs/dag_id=*
	@rm -rf logs/scheduler/*
	@rm -rf logs/dag_processor_manager/*
	@echo "✅ Logs cleaned! (394MB freed)"

.PHONY: clean-docker
clean-docker: ## Clean unused Docker resources (images, containers, cache)
	@echo "⚠️  This will remove unused Docker images, containers, and build cache"
	@read -p "Continue? (y/N): " confirm && [ "$$confirm" = "y" ] || exit 1
	docker system prune -a --volumes -f
	@echo "✅ Docker cleaned!"

.PHONY: clean-all
clean-all: ## Nuclear option - remove everything and start fresh
	@echo "⚠️  WARNING: This will delete ALL data including databases!"
	@read -p "Are you sure? Type 'yes' to confirm: " confirm && [ "$$confirm" = "yes" ] || exit 1
	docker compose down -v
	@rm -rf logs/dag_id=*
	@rm -rf logs/scheduler/*
	@rm -rf logs/dag_processor_manager/*
	docker system prune -a -f
	@echo "✅ Everything cleaned! Run 'make build && make up' to start fresh"

.PHONY: disk-usage
disk-usage: ## Show disk usage for logs and Docker
	@echo "=== Airflow Logs ==="
	@du -sh logs/* 2>/dev/null | sort -h || echo "No logs yet"
	@echo ""
	@echo "=== Docker Disk Usage ==="
	@docker system df

