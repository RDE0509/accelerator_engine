# Real Estate Data Accelerator. Run `make help`.
# GNU make (Linux, macOS, WSL or Git Bash on Windows). Every target is a plain command you can also run by hand.
SHELL := /bin/bash
COMPOSE := docker compose
PY := uv run python
FILE ?= data/synthetic/unit_inventory/clean.csv
DATASET ?= units_files
BACKUP_DIR ?= backups/$(shell date +%Y%m%d-%H%M%S)

OM_COMPOSE := $(COMPOSE) -f docker-compose.yml -f docker-compose.openmetadata.yml

.PHONY: help install env up up-metadata ui down ps logs seed test test-pg test-all lint fmt run-file synth perf spike openapi backup restore

help:  ## show targets
	@grep -E '^[a-z-]+:.*?## ' $(MAKEFILE_LIST) | awk -F':.*?## ' '{printf "  %-10s %s\n", $$1, $$2}'

install:  ## install the development environment (uv)
	uv sync

.env:
	$(PY) tools/make_env.py

env: .env  ## create .env with random local secrets

up:  ## build and start every service and wait for the health checks (UI: http://localhost:8501)
	$(PY) tools/make_env.py
	$(COMPOSE) up -d --build --wait

up-metadata:  ## as up, plus OpenMetadata (catalog + lineage, http://localhost:8585); ~3 GB more RAM
	$(PY) tools/make_env.py
	$(OM_COMPOSE) up -d --build --wait

ui:  ## run the Streamlit UI locally against the API on localhost:8000
	uv run --group ui streamlit run ui/app.py

down:  ## stop everything, OpenMetadata included (volumes are kept; `down -v` also deletes data)
	$(OM_COMPOSE) down

ps:  ## service status
	$(COMPOSE) ps

logs:  ## follow logs
	$(COMPOSE) logs -f --tail=200

seed:  ## demo users, demo source connection, demo datasets and synthetic files in ./data/synthetic
	$(COMPOSE) exec -T worker python -m tools.synthetic.generator --out /data/synthetic
	$(COMPOSE) exec -T worker python -m tools.demo.seed_demo

test:  ## unit + golden + end-to-end tests (no services needed)
	uv run --group ui pytest -m "not slow and not postgres"

test-pg:  ## PostgreSQL tests against a throwaway container
	docker rm -f rda-pg-test >/dev/null 2>&1 || true
	docker run -d --name rda-pg-test -e POSTGRES_PASSWORD=pg -p 55432:5432 postgres:16-alpine >/dev/null
	until docker exec rda-pg-test pg_isready -U postgres >/dev/null 2>&1; do sleep 1; done
	RDA_TEST_PG_URL=postgresql+psycopg://postgres:pg@localhost:55432/postgres uv run pytest -m postgres; \
	  code=$$?; docker rm -f rda-pg-test >/dev/null; exit $$code

test-all: test test-pg perf  ## everything, including the 500,000-row performance run

lint:  ## ruff + mypy
	uv run ruff check src tests tools airflow ui
	uv run ruff format --check src tests tools airflow ui
	uv run mypy

fmt:  ## format and auto-fix
	uv run ruff format src tests tools airflow ui
	uv run ruff check --fix src tests tools airflow ui

run-file:  ## upload FILE to DATASET through the running API: make run-file FILE=path.csv DATASET=units_files
	$(COMPOSE) exec -T worker python -m tools.demo.upload --dataset $(DATASET) --file /data/$(patsubst data/%,%,$(FILE))

synth:  ## synthetic files in ./data/synthetic (LARGE=1 adds the 500,000 x 40 file)
	$(PY) -m tools.synthetic.generator --out data/synthetic $(if $(LARGE),--large,)

perf:  ## 500,000 x 40 increment end to end; writes docs/performance_results.md
	$(PY) -m tools.perf.pipeline_perf --out docs/performance_results.md

spike:  ## Polars read spike; writes docs/spike_results.md
	$(PY) -m tools.perf.spike --out docs/spike_results.md

openapi:  ## regenerate docs/openapi.json
	$(PY) -m rda.cli openapi --out docs/openapi.json

backup:  ## app DB + target DB dumps, object storage mirror and connection store into backups/<timestamp>
	mkdir -p $(BACKUP_DIR)
	$(COMPOSE) exec -T postgres-app pg_dump -U rda -Fc rda_app > $(BACKUP_DIR)/rda_app.dump
	$(COMPOSE) exec -T postgres-source pg_dump -U postgres -Fc rda_demo > $(BACKUP_DIR)/rda_demo.dump
	$(COMPOSE) run --rm -T -v "$(CURDIR)/$(BACKUP_DIR):/backup" -v "$(CURDIR)/infra/minio:/scripts:ro" \
	  --entrypoint /bin/sh minio-init /scripts/mirror.sh backup
	$(COMPOSE) run --rm -T --no-deps -v "$(CURDIR)/$(BACKUP_DIR):/backup" --entrypoint /bin/sh worker \
	  -c "cp -a /secrets /backup/secrets"
	@echo "backup written to $(BACKUP_DIR)"

restore:  ## restore BACKUP_DIR=backups/<timestamp> (stops the writers first)
	@test -d "$(BACKUP_DIR)" || (echo "set BACKUP_DIR=backups/<timestamp>" && exit 1)
	$(COMPOSE) stop api airflow-scheduler airflow-webserver worker
	$(COMPOSE) exec -T postgres-app pg_restore -U rda -d rda_app --clean --if-exists < $(BACKUP_DIR)/rda_app.dump
	$(COMPOSE) exec -T postgres-source pg_restore -U postgres -d rda_demo --clean --if-exists < $(BACKUP_DIR)/rda_demo.dump
	$(COMPOSE) run --rm -T -v "$(CURDIR)/$(BACKUP_DIR):/backup" -v "$(CURDIR)/infra/minio:/scripts:ro" \
	  --entrypoint /bin/sh minio-init /scripts/mirror.sh restore
	$(COMPOSE) run --rm -T --no-deps -v "$(CURDIR)/$(BACKUP_DIR):/backup" --entrypoint /bin/sh worker \
	  -c "cp -a /backup/secrets/. /secrets/"
	$(COMPOSE) up -d --wait
