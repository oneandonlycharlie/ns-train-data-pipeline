# Local developer workflow and one-command Databricks Asset Bundle deploy (Block #4).
# Usage:
#   make check                  # Run lint, unit tests, and strict bundle validate (ENV=dev)
#   make deploy                 # Validate and deploy bundle to dev (default)
#   make deploy ENV=prod        # Validate and deploy bundle to prod
#   make run-smoke              # Trigger ns_delay_smoke_test job in ENV

ENV ?= dev
RUFF ?= ruff
PYTEST ?= pytest
DATABRICKS ?= databricks

.DEFAULT_GOAL := help
.PHONY: help lint test validate check deploy run-smoke

help:
	@printf "ns_delay pipeline commands (ENV=%s)\n\n" "$(ENV)"
	@printf "Targets:\n"
	@printf "  make help        Show this help message\n"
	@printf "  make lint        Run Ruff linter across the repository\n"
	@printf "  make test        Run pytest unit test suite\n"
	@printf "  make validate    Validate Databricks Asset Bundle strictly for ENV\n"
	@printf "  make check       Run lint, test, and validate\n"
	@printf "  make deploy      Validate and deploy Databricks Asset Bundle to ENV\n"
	@printf "  make run-smoke   Run ns_delay_smoke_test Databricks job in ENV\n"
	@printf "\nExamples:\n"
	@printf "  make deploy\n"
	@printf "  make deploy ENV=prod\n"
	@printf "  make run-smoke ENV=dev\n"

lint:
	$(RUFF) check .

test:
	$(PYTEST) -v

validate:
	$(DATABRICKS) bundle validate -t $(ENV) --strict

check: lint test validate

deploy: validate
	$(DATABRICKS) bundle deploy -t $(ENV)

run-smoke:
	$(DATABRICKS) bundle run ns_delay_smoke_test -t $(ENV)
