# Acme Payments settlement batch: local workflow.
SHELL := /usr/bin/env bash
COMPOSE ?= docker compose

# make simulate [DAYS=3] [SEED=42] [SCENARIO=demo|random|on_time|late|missing|bad_trailer|bad_checksum]
#               [DATE=YYYY-MM-DD] [SCHEME=NOVA|ORBIT|QUASAR] [TODAY=YYYY-MM-DD]
DAYS ?= 3
SEED ?= 42
SCENARIO ?= demo
SIM_ARGS = --days $(DAYS) --seed $(SEED) --scenario $(SCENARIO) \
           $(if $(DATE),--date $(DATE)) $(if $(SCHEME),--scheme $(SCHEME)) $(if $(TODAY),--today $(TODAY))

# make rerun DATE=YYYY-MM-DD [TASK=validate_files]
# Clears TASK and everything downstream of it for one business date (Control-M "rerun").
# The run for business date D has logical date D 04:00 UTC (the default schedule).
TASK ?= validate_files

.PHONY: help up simulate rerun test down logs

help: ## List targets
	@grep -E '^[a-z]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "} {printf "  %-9s %s\n", $$1, $$2}'

.env:
	cp .env.example .env
	echo "AIRFLOW_UID=$$(id -u)" >> .env
	echo "SETTLEMENT_START_DATE=$$(date -u -d '3 days ago' +%F 2>/dev/null || date -u -v-3d +%F)" >> .env

up: .env ## Build and start Airflow, SFTP, Postgres and Mailpit
	$(COMPOSE) up -d --build
	bash scripts/wait-for-airflow.sh

simulate: ## Drop scheme files on SFTP and seed the ledger (DAYS, SEED, SCENARIO, DATE, SCHEME)
	$(COMPOSE) --profile tools run --rm simulator $(SIM_ARGS)

rerun: ## Rerun a business date from TASK on (DATE=YYYY-MM-DD, TASK=validate_files)
	@test -n "$(DATE)" || (echo "usage: make rerun DATE=YYYY-MM-DD [TASK=validate_files]" && exit 2)
	$(COMPOSE) exec airflow-scheduler airflow tasks clear daily_settlement \
	  --task-regex '^$(TASK)$$' --downstream \
	  --start-date $(DATE)T04:00:00+00:00 --end-date $(DATE)T04:00:00+00:00 --yes

test: ## ruff + mypy + pytest (unit, DAG integrity, end-to-end) inside Docker
	$(COMPOSE) --profile test build tests
	$(COMPOSE) --profile test run --rm tests

down: ## Stop everything and delete the volumes (metadata DB, warehouse, logs)
	$(COMPOSE) --profile tools --profile test down --volumes --remove-orphans

logs: ## Follow scheduler and triggerer logs
	$(COMPOSE) logs -f airflow-scheduler airflow-triggerer
