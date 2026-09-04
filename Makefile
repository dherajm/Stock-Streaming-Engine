.PHONY: help venv install test test-cov lint format format-check typecheck check clean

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
	$(PYTHON) -m pytest

test-cov:
	$(PYTHON) -m pytest --cov=shared --cov=services --cov=simulator tests/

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
