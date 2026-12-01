# Real-Time E-commerce CDC Lakehouse — local Make targets
REPO_ROOT := $(abspath $(dir $(lastword $(MAKEFILE_LIST))))
COMPOSE := docker compose -f "$(REPO_ROOT)/docker-compose.yml"
SCRIPTS := $(REPO_ROOT)/scripts

.PHONY: help sync up-postgres up-m1 down wait-m1 cdc-prereqs register-connector \
	verify-snapshot verify-cdc-ops seed-smoke m1-demo logs-m1 java-connect

help:
	@echo "M0:  make up-postgres | make seed-smoke"
	@echo "M1:  make up-m1 | make wait-m1 | make cdc-prereqs | make register-connector"
	@echo "     make verify-snapshot | make verify-cdc-ops | make m1-demo"
	@echo "Ops: make logs-m1 | make java-connect | make down"

sync:
	cd "$(REPO_ROOT)" && uv sync

up-postgres:
	$(COMPOSE) up -d postgres-source
	$(COMPOSE) ps postgres-source

# Writer-ready CDC stack for M1 (no Bronze writer / MinIO yet).
up-m1:
	$(COMPOSE) up -d --build postgres-source kafka kafka-connect
	$(COMPOSE) ps

down:
	$(COMPOSE) down

wait-m1:
	bash "$(SCRIPTS)/wait_for_services.sh"

cdc-prereqs:
	bash "$(SCRIPTS)/ensure_cdc_prereqs.sh"

register-connector:
	bash "$(SCRIPTS)/register_connector.sh"

verify-snapshot:
	bash "$(SCRIPTS)/verify_snapshot.sh"

verify-cdc-ops:
	bash "$(SCRIPTS)/verify_cdc_ops.sh"

seed-smoke:
	cd "$(REPO_ROOT)" && uv run ecommerce-seed --profile smoke --seed 42 --truncate

java-connect:
	$(COMPOSE) exec -T kafka-connect java -version

logs-m1:
	$(COMPOSE) logs --tail=100 postgres-source kafka kafka-connect

# Full M1 demo path (assumes .env present). Seed BEFORE first connector start.
m1-demo: sync up-m1 wait-m1 seed-smoke cdc-prereqs register-connector verify-snapshot verify-cdc-ops
	@echo "M1 demo complete."
