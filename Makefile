.PHONY: help venv install test test-all test-integration test-cov lint format format-check typecheck check clean \
	infra-up infra-down infra-status infra-logs infra-clean infra-verify topics app-up app-down \
	run-simulator run-gateway run-processor run-api dlq-list \
	frontend-install frontend-dev frontend-test frontend-build load-test

PYTHON ?= .venv/bin/python
UV ?= $(shell command -v uv 2>/dev/null)

help:
	@echo "Fault-Tolerant Real-Time Market Data Streaming Platform"
	@echo ""
	@echo "Available targets:"
	@echo "  venv          - Create Python virtual environment (.venv)"
	@echo "  install       - Create virtual environment and install dependencies"
	@echo "  test          - Run pytest test suite"
	@echo "  test-cov      - Run pytest with code coverage"
	@echo "  lint          - Run Ruff linter"
	@echo "  format        - Automatically format code with Ruff"
	@echo "  format-check  - Check code formatting without modifying"
	@echo "  typecheck     - Run Mypy static type checker"
	@echo "  check         - Run format-check, lint, typecheck, and test"
	@echo "  clean         - Remove virtual environment, cache, and build artifacts"
	@echo "  infra-up      - Start Docker Compose infrastructure (Kafka, Redis, Prometheus, Grafana)"
	@echo "  infra-down    - Stop Docker Compose infrastructure"
	@echo "  infra-status  - Check health and status of Docker Compose services"
	@echo "  infra-logs    - Tail logs from Docker Compose services"
	@echo "  infra-clean   - Stop infrastructure and remove persistent volumes"
	@echo "  infra-verify  - Run integration tests to verify infrastructure connectivity"
	@echo "  topics        - Create Kafka topics on a native broker (Docker does this itself)"
	@echo "  app-up        - Start infrastructure + all application services in Docker"
	@echo "  app-down      - Stop all Docker services"
	@echo "  test-integration - Run integration tests (needs Kafka + Redis)"
	@echo "  run-simulator / run-gateway / run-processor / run-api - Run a service locally"
	@echo "  dlq-list      - List records in the dead-letter queue"
	@echo "  frontend-install / frontend-dev / frontend-test / frontend-build"
	@echo "  load-test     - Run the load test (RATES, DURATION, PROCESSORS, LABEL)"

venv:
	@if [ ! -d ".venv" ]; then \
		if [ -n "$(UV)" ]; then \
			echo "Creating virtual environment using uv (Python 3.12)..."; \
			$(UV) venv --python 3.12 .venv; \
		else \
			echo "Creating virtual environment using python3..."; \
			python3 -m venv .venv; \
		fi; \
	fi

install: venv
	@if [ -n "$(UV)" ]; then \
		echo "Installing dependencies using uv..."; \
		$(UV) pip install -e ".[dev]"; \
	else \
		echo "Installing dependencies using pip..."; \
		.venv/bin/pip install --upgrade pip; \
		.venv/bin/pip install -e ".[dev]"; \
	fi

test:
	$(PYTHON) -m pytest tests/unit

test-all:
	$(PYTHON) -m pytest

test-integration:
	$(PYTHON) -m pytest tests/integration

test-cov:
	$(PYTHON) -m pytest --cov=shared --cov=services --cov=simulator tests/unit

lint:
	$(PYTHON) -m ruff check .

format:
	$(PYTHON) -m ruff format .

format-check:
	$(PYTHON) -m ruff format --check .

typecheck:
	$(PYTHON) -m mypy shared services simulator tests

check: format-check lint typecheck test

clean:
	rm -rf .venv build dist *.egg-info .pytest_cache .coverage htmlcov .mypy_cache .ruff_cache
	find . -type d -name "__pycache__" -exec rm -rf {} +

infra-up:
	docker compose up -d

infra-down:
	docker compose down

infra-status:
	docker compose ps

infra-logs:
	docker compose logs -f

infra-clean:
	docker compose down -v

infra-verify:
	$(PYTHON) -m pytest -m integration tests/integration/test_infrastructure.py

run-simulator:
	$(PYTHON) -m simulator

run-gateway:
	$(PYTHON) -m services.feed_gateway

run-processor:
	$(PYTHON) -m services.stream_processor

run-api:
	$(PYTHON) -m services.api

dlq-list:
	$(PYTHON) -m services.dlq_replayer list

topics:
	$(PYTHON) scripts/create_topics.py

app-up:
	docker compose --profile app up -d --build

app-down:
	docker compose --profile app down

frontend-install:
	npm --prefix frontend ci

frontend-dev:
	npm --prefix frontend run dev

frontend-test:
	npm --prefix frontend test

frontend-build:
	npm --prefix frontend run build

RATES ?= 1000,10000,50000,100000
DURATION ?= 30
PROCESSORS ?= 1
LABEL ?= run
load-test:
	$(PYTHON) load-tests/run_load_test.py --rates $(RATES) --duration $(DURATION) \
		--processors $(PROCESSORS) --label $(LABEL)
