# Real-Time E-commerce CDC Lakehouse — local Make targets
REPO_ROOT := $(abspath $(dir $(lastword $(MAKEFILE_LIST))))
COMPOSE := docker compose -f "$(REPO_ROOT)/docker-compose.yml"
SCRIPTS := $(REPO_ROOT)/scripts

# Prefer an installed JDK; fall back to the project-known JDK 19 path when present.
JAVA_HOME ?= $(shell /usr/libexec/java_home 2>/dev/null || true)
ifeq ($(strip $(JAVA_HOME)),)
  ifneq (,$(wildcard /Library/Java/JavaVirtualMachines/jdk-19.jdk/Contents/Home))
    JAVA_HOME := /Library/Java/JavaVirtualMachines/jdk-19.jdk/Contents/Home
  endif
endif
export JAVA_HOME
export AWS_EC2_METADATA_DISABLED ?= true

COMPOSE_AIRFLOW := docker compose -f "$(REPO_ROOT)/docker-compose.yml" -f "$(REPO_ROOT)/docker-compose.airflow.yml"
DAG_ID ?= ecommerce_lakehouse

.PHONY: help sync up-postgres up-m1 up-m2 down wait-m1 wait-m2 cdc-prereqs register-connector \
	verify-snapshot verify-cdc-ops verify-bronze verify-silver verify-m4 seed-smoke \
	m1-demo m2-demo m3-demo m4-demo m5-demo \
	bronze-writer bronze-fi bootstrap-minio ensure-spark-jars process-bronze process-bronze-replay \
	simulate simulate-smoke test-m4 test-m5 \
	airflow-up airflow-down airflow-ps airflow-logs airflow-init \
	airflow-list airflow-trigger airflow-unpause pipeline-health \
	logs-m1 logs-m2 java-connect

help:
	@echo "M0:  make up-postgres | make seed-smoke"
	@echo "M1:  make up-m1 | make wait-m1 | make cdc-prereqs | make register-connector"
	@echo "     make verify-snapshot | make verify-cdc-ops | make m1-demo"
	@echo "M2:  make up-m2 | make wait-m2 | make bootstrap-minio | make bronze-writer"
	@echo "     make verify-bronze | make bronze-fi | make m2-demo"
	@echo "M3:  make ensure-spark-jars | make process-bronze | make verify-silver"
	@echo "     make process-bronze-replay | make m3-demo"
	@echo "M4:  make simulate | make process-bronze | make verify-m4 | make m4-demo"
	@echo "     make test-m4"
	@echo "M5:  make airflow-up | make airflow-list | make airflow-trigger | make m5-demo"
	@echo "     make test-m5 | make pipeline-health | make airflow-down"
	@echo "Ops: make logs-m1 | make logs-m2 | make java-connect | make down"

sync:
	cd "$(REPO_ROOT)" && uv sync --extra dev --extra spark

up-postgres:
	$(COMPOSE) up -d postgres-source
	$(COMPOSE) ps postgres-source

# Writer-ready CDC stack for M1 (no Bronze writer / MinIO yet).
up-m1:
	$(COMPOSE) up -d --build postgres-source kafka kafka-connect
	$(COMPOSE) ps

# M2 adds MinIO (+ bucket bootstrap) to the M1 stack.
up-m2:
	$(COMPOSE) up -d --build postgres-source kafka kafka-connect minio minio-init
	$(COMPOSE) ps

down:
	$(COMPOSE) down

wait-m1:
	bash "$(SCRIPTS)/wait_for_services.sh"

wait-m2:
	WAIT_FOR_MINIO=1 bash "$(SCRIPTS)/wait_for_services.sh"

cdc-prereqs:
	bash "$(SCRIPTS)/ensure_cdc_prereqs.sh"

register-connector:
	bash "$(SCRIPTS)/register_connector.sh"

verify-snapshot:
	bash "$(SCRIPTS)/verify_snapshot.sh"

verify-cdc-ops:
	bash "$(SCRIPTS)/verify_cdc_ops.sh"

verify-bronze:
	cd "$(REPO_ROOT)" && uv run python "$(SCRIPTS)/verify_bronze_manifests.py"

verify-silver:
	cd "$(REPO_ROOT)" && uv run python "$(SCRIPTS)/verify_silver.py"

verify-m4:
	cd "$(REPO_ROOT)" && uv run python "$(SCRIPTS)/verify_m4.py"

bootstrap-minio:
	cd "$(REPO_ROOT)" && uv run python "$(SCRIPTS)/bootstrap_minio_bucket.py"

ensure-spark-jars:
	bash "$(SCRIPTS)/ensure_spark_jars.sh"

process-bronze: ensure-spark-jars
	cd "$(REPO_ROOT)" && uv run ecommerce-process-bronze

process-bronze-replay: ensure-spark-jars
	cd "$(REPO_ROOT)" && uv run ecommerce-process-bronze --force-replay

bronze-writer:
	cd "$(REPO_ROOT)" && uv run ecommerce-bronze-writer

bronze-fi:
	cd "$(REPO_ROOT)" && uv run python "$(SCRIPTS)/fi_bronze_offset_protocol.py"

seed-smoke:
	cd "$(REPO_ROOT)" && uv run ecommerce-seed --profile smoke --seed 42 --truncate

java-connect:
	$(COMPOSE) exec -T kafka-connect java -version

logs-m1:
	$(COMPOSE) logs --tail=100 postgres-source kafka kafka-connect

logs-m2:
	$(COMPOSE) logs --tail=100 postgres-source kafka kafka-connect minio

# Full M1 demo path (assumes .env present). Seed BEFORE first connector start.
m1-demo: sync up-m1 wait-m1 seed-smoke cdc-prereqs register-connector verify-snapshot verify-cdc-ops
	@echo "M1 demo complete."

# M2 demo: reuse running CDC stack when possible; land snapshot/live events into MinIO.
m2-demo: sync up-m2 wait-m2 bootstrap-minio bronze-fi
	@echo "Running Bronze writer briefly to land CDC topics..."
	cd "$(REPO_ROOT)" && BRONZE_BATCH_MAX_RECORDS=100 BRONZE_BATCH_MAX_AGE_SECONDS=5 BRONZE_MAX_RUNTIME_SECONDS=90 \
		uv run ecommerce-bronze-writer
	$(MAKE) verify-bronze
	@echo "M2 demo complete."

# M3 demo: process existing Bronze manifests into Iceberg Silver/Gold; verify idempotent replay.
m3-demo: sync ensure-spark-jars
	@echo "Processing Bronze manifests into Silver/Gold..."
	$(MAKE) process-bronze
	$(MAKE) verify-silver
	@echo "Replaying same manifests (force) to assert idempotency..."
	$(MAKE) process-bronze-replay
	$(MAKE) verify-silver
	@echo "M3 demo complete."

# Finite Postgres transaction workload for live CDC (requires running Postgres + seed).
SIMULATOR_PROFILE ?= smoke
SIMULATOR_RATE ?= 2
SIMULATOR_DURATION ?= 30
SIMULATOR_SEED ?= 42

simulate:
	cd "$(REPO_ROOT)" && uv run ecommerce-simulate \
		--profile "$(SIMULATOR_PROFILE)" \
		--rate "$(SIMULATOR_RATE)" \
		--duration "$(SIMULATOR_DURATION)" \
		--seed "$(SIMULATOR_SEED)"

simulate-smoke:
	$(MAKE) simulate SIMULATOR_PROFILE=smoke SIMULATOR_RATE=2 SIMULATOR_DURATION=30

test-m4:
	cd "$(REPO_ROOT)" && uv run pytest tests/unit/test_customer_scd2.py \
		tests/unit/test_inventory_movements.py \
		tests/unit/test_data_quality.py \
		tests/unit/test_transaction_simulator.py \
		tests/unit/test_reliability_replay.py \
		tests/unit/test_normalizer.py -q

# M4 demo: process Bronze with SCD2/movements/DQ, verify, force-replay for idempotency.
m4-demo: sync ensure-spark-jars test-m4
	@echo "Processing Bronze with M4 reliability path (SCD2, movements, DQ)..."
	$(MAKE) process-bronze
	$(MAKE) verify-m4
	@echo "Replaying same manifests (force) to assert idempotent history/movements..."
	$(MAKE) process-bronze-replay
	$(MAKE) verify-m4
	@echo "M4 demo complete."

# --- M5 Airflow orchestration -------------------------------------------------

airflow-init:
	$(COMPOSE_AIRFLOW) up airflow-init

airflow-up: airflow-init
	$(COMPOSE_AIRFLOW) up -d postgres-airflow airflow-apiserver airflow-scheduler airflow-dag-processor
	@echo "Airflow UI: http://127.0.0.1:$${AIRFLOW_UI_PORT:-8080} (user/pass from .env, default airflow/airflow)"
	$(COMPOSE_AIRFLOW) ps postgres-airflow airflow-apiserver airflow-scheduler airflow-dag-processor

airflow-down:
	$(COMPOSE_AIRFLOW) stop airflow-apiserver airflow-scheduler airflow-dag-processor airflow-init postgres-airflow || true
	$(COMPOSE_AIRFLOW) rm -f airflow-apiserver airflow-scheduler airflow-dag-processor airflow-init postgres-airflow || true

airflow-ps:
	$(COMPOSE_AIRFLOW) ps postgres-airflow airflow-apiserver airflow-scheduler airflow-dag-processor

airflow-logs:
	$(COMPOSE_AIRFLOW) logs --tail=120 airflow-apiserver airflow-scheduler airflow-dag-processor

airflow-list:
	$(COMPOSE_AIRFLOW) exec -T airflow-apiserver airflow dags list

airflow-unpause:
	$(COMPOSE_AIRFLOW) exec -T airflow-apiserver airflow dags unpause -y "$(DAG_ID)"

airflow-trigger:
	$(COMPOSE_AIRFLOW) exec -T airflow-apiserver airflow dags unpause -y "$(DAG_ID)"
	$(COMPOSE_AIRFLOW) exec -T airflow-apiserver airflow dags trigger "$(DAG_ID)"

pipeline-health:
	bash "$(SCRIPTS)/orchestration/check_pipeline_health.sh"
	cd "$(REPO_ROOT)" && uv run python monitoring/healthcheck.py || true

test-m5:
	cd "$(REPO_ROOT)" && uv run pytest tests/unit/test_airflow_dags.py -q

# M5 demo: DAG parse tests → Airflow up → list DAGs → trigger lakehouse DAG.
m5-demo: sync test-m5 airflow-up
	@echo "Waiting for Airflow API..."
	@i=0; while [ $$i -lt 36 ]; do \
	  if curl -sf "http://127.0.0.1:$${AIRFLOW_UI_PORT:-8080}/api/v2/monitor/health" >/dev/null 2>&1; then break; fi; \
	  i=$$((i+1)); sleep 5; \
	done
	$(MAKE) airflow-list
	$(MAKE) airflow-trigger DAG_ID=ecommerce_lakehouse
	@echo "M5 demo: DAG listed and triggered. UI http://127.0.0.1:$${AIRFLOW_UI_PORT:-8080}"
	@echo "Host processing (if Bronze already landed): make process-bronze && make verify-m4"
	@echo "M5 demo complete."
