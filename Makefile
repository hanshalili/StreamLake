.PHONY: help up down logs topics produce submit-bronze submit-silver submit-gold submit-all \
        flink-ui kafka-ui tf-init tf-plan tf-apply tf-destroy test lint clean

SHELL := /bin/bash
COMPOSE := docker compose
FLINK_JM := sl-flink-jobmanager

help: ## Show this help message
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-20s\033[0m %s\n", $$1, $$2}'

# =============================================================================
# Docker Compose
# =============================================================================

up: ## Start all services in detached mode
	@echo "Starting Stream Lake services..."
	$(COMPOSE) up -d
	@echo "Services started. Run 'make topics' to create Kafka topics."

down: ## Stop all services
	$(COMPOSE) down

logs: ## Follow logs for all services
	$(COMPOSE) logs -f

logs-producer: ## Follow producer logs
	$(COMPOSE) logs -f producer

logs-flink: ## Follow Flink jobmanager logs
	$(COMPOSE) logs -f flink-jobmanager flink-taskmanager

status: ## Show running container status
	$(COMPOSE) ps

# =============================================================================
# Kafka
# =============================================================================

topics: ## Create all Kafka topics
	@echo "Creating Kafka topics..."
	@$(COMPOSE) exec kafka bash /etc/kafka/scripts/create_topics.sh
	@echo "Topics created."

list-topics: ## List all Kafka topics
	$(COMPOSE) exec kafka kafka-topics --list --bootstrap-server localhost:29092

# =============================================================================
# Producer
# =============================================================================

produce: ## Run the event producer (Ctrl+C to stop)
	$(COMPOSE) exec producer python main.py --rate $${RATE:-10}

produce-dry-run: ## Run producer in dry-run mode (no Kafka)
	$(COMPOSE) exec producer python main.py --dry-run --rate 5 --duration 10

# =============================================================================
# Flink Jobs
# =============================================================================

submit-bronze: ## Submit the Bronze ingestion job to Flink
	@echo "Submitting bronze_job.py to Flink..."
	$(COMPOSE) exec $(FLINK_JM) flink run --detached -py /opt/flink/jobs/bronze_job.py
	@echo "Bronze job submitted. Check http://localhost:8081"

submit-silver: ## Submit the Silver transformation job
	@echo "Submitting silver_job.py to Flink..."
	$(COMPOSE) exec $(FLINK_JM) flink run --detached -py /opt/flink/jobs/silver_job.py
	@echo "Silver job submitted."

submit-gold: ## Submit the Gold aggregation job
	@echo "Submitting gold_job.py to Flink..."
	$(COMPOSE) exec $(FLINK_JM) flink run --detached -py /opt/flink/jobs/gold_job.py
	@echo "Gold job submitted."

submit-all: submit-bronze submit-silver submit-gold ## Submit all three Flink jobs in order
	@echo "All jobs submitted."

flink-jobs: ## List running Flink jobs
	$(COMPOSE) exec $(FLINK_JM) flink list

cancel-jobs: ## Cancel all running Flink jobs
	@$(COMPOSE) exec $(FLINK_JM) flink list -r 2>/dev/null | \
		grep -oE '[a-f0-9]{32}' | \
		xargs -I{} $(COMPOSE) exec $(FLINK_JM) flink cancel {}

# =============================================================================
# Web UIs
# =============================================================================

flink-ui: ## Open Flink Web UI in browser
	@open http://localhost:8081 || xdg-open http://localhost:8081

kafka-ui: ## Open Kafka UI in browser
	@open http://localhost:8080 || xdg-open http://localhost:8080

# =============================================================================
# Terraform
# =============================================================================

tf-init: ## Initialize Terraform
	terraform -chdir=infra init

tf-plan: ## Run Terraform plan
	terraform -chdir=infra plan

tf-apply: ## Apply Terraform infrastructure
	terraform -chdir=infra apply

tf-destroy: ## Destroy Terraform infrastructure
	@echo "WARNING: This will destroy all AWS resources. Press Ctrl+C to cancel."
	@sleep 5
	terraform -chdir=infra destroy

tf-output: ## Show Terraform outputs
	terraform -chdir=infra output

# =============================================================================
# Testing
# =============================================================================

test: ## Run all tests
	python3 -m pip install -r producer/requirements.txt -r producer/requirements-dev.txt -q
	python3 -m pytest tests/ -v --tb=short

test-coverage: ## Run tests with coverage report
	python3 -m pip install -r producer/requirements.txt -r producer/requirements-dev.txt -q
	python3 -m pytest tests/ -v --cov=producer --cov-report=term-missing

# =============================================================================
# Code Quality
# =============================================================================

lint: ## Lint Python code with ruff
	ruff check producer/ flink/jobs/

format: ## Format Python code with ruff
	ruff format producer/ flink/jobs/

typecheck: ## Run mypy type checking
	mypy producer/ --ignore-missing-imports

# =============================================================================
# Cleanup
# =============================================================================

clean: ## Stop containers and remove volumes
	$(COMPOSE) down -v --remove-orphans
	@echo "Cleaned up all containers and volumes."

clean-checkpoints: ## Remove Flink checkpoint data
	$(COMPOSE) exec $(FLINK_JM) rm -rf /opt/flink/checkpoints/* 2>/dev/null || true

reset: ## Full reset: clean, restart, and recreate topics
	$(COMPOSE) down -v --remove-orphans
	$(COMPOSE) up -d zookeeper kafka kafka-ui flink-jobmanager flink-taskmanager
	@echo "Waiting 20s for Kafka to become healthy..."
	@sleep 20
	$(COMPOSE) exec kafka bash /etc/kafka/scripts/create_topics.sh
	$(COMPOSE) up -d producer
	@echo "Stack reset complete."
