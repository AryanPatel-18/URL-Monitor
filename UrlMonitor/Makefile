# Monitor URLs — Developer Task Runner
# Run from inside UrlMonitor/ (works on Windows cmd.exe and Unix shells).

ifeq ($(OS),Windows_NT)
  SHELL := cmd.exe
  MVNW := .\mvnw.cmd
else
  MVNW := ./mvnw
endif

COMPOSE := docker compose -f Docker.yml
COMPOSE_PROD := docker compose -f Docker.yml -f Docker.prod.yml
COMPOSE_HA := $(COMPOSE_PROD) -f Docker.ha.yml

KAFKA_MODE ?= dev
ifeq ($(KAFKA_MODE),ha)
  KAFKA_BOOTSTRAP ?= kafka-1:29092
  KAFKA_SERVICE ?= kafka-1
  BACKUP_COMPOSE_FILES ?= Docker.yml,Docker.prod.yml,Docker.ha.yml
else
  KAFKA_BOOTSTRAP ?= kafka:29092
  KAFKA_SERVICE ?= kafka
  BACKUP_COMPOSE_FILES ?= Docker.yml,Docker.prod.yml
endif

.DEFAULT_GOAL := help

.PHONY: help env-init up up-core up-all up-observability down-observability up-loadtest down-loadtest k6-api k6-e2e k6-test-all k6-all prod-config prod-up prod-down prod-ps ha-config ha-up ha-down kafka-apply-configs backup-db down down-v restart ps logs logs-postgres logs-redis logs-kafka logs-api db-shell redis-cli kafka-topics docker-pull docker-build build test run clean

help:
	@echo Monitor URLs - Available Make Targets:
	@echo   make env-init          Copy .env.example to .env if .env does not exist
	@echo   make up                Start PostgreSQL, Redis, and Kafka containers
	@echo   make up-core           Start only PostgreSQL and Redis (Phase 1 minimal infra)
	@echo   make up-all            Build and start PostgreSQL, Redis, Kafka, and API containers
	@echo   make up-observability  Build and start core infra, API, Prometheus, and Grafana
	@echo   make down-observability Stop observability containers (Prometheus, Grafana)
	@echo   make up-loadtest       Start core infra, observability, mock-target:8089, and loadtest-profile API
	@echo   make down-loadtest     Stop loadtest mock-target container
	@echo   make k6-api            Run k6 API CRUD benchmark (k6/api-crud.js)
	@echo   make k6-e2e            Run k6 C-1 1,000-request pipeline E2E benchmark (k6/pipeline-e2e.js)
	@echo   make k6-test-all       Run k6 concurrent POST /test-all burst benchmark (k6/test-all-burst.js)
	@echo   make k6-all            Run full k6 suite (api-crud, test-all-burst, pipeline-e2e)
	@echo   make prod-config       Validate merged Docker.yml + Docker.prod.yml Compose config
	@echo   make prod-up           Build and start separated multi-role production stack
	@echo   make prod-down         Stop separated multi-role production stack
	@echo   make prod-ps           Show status of production multi-role services
	@echo   make ha-config         Validate merged Docker.yml + Docker.prod.yml + Docker.ha.yml config
	@echo   make ha-up             Build and start 3-broker KRaft HA production stack
	@echo   make ha-down           Stop 3-broker KRaft HA production stack
	@echo   make kafka-apply-configs Apply K-9/K-2 topic configs (override KAFKA_MODE=ha KAFKA_SERVICE=kafka-1 KAFKA_BOOTSTRAP=kafka-1:29092)
	@echo   make backup-db         Run C-7 Option B cold-stop raw PostgreSQL Docker volume backup
	@echo   make down              Stop all containers across app, observability, loadtest, and k6 profiles
	@echo   make down-v            Stop all containers and remove volumes
	@echo   make restart           Restart all running containers
	@echo   make ps                Show status of compose services across all profiles
	@echo   make logs           Tail PostgreSQL, Redis, and Kafka logs
	@echo   make logs-postgres  Tail PostgreSQL logs
	@echo   make logs-redis     Tail Redis logs
	@echo   make logs-kafka     Tail Kafka logs
	@echo   make logs-api       Tail API container logs
	@echo   make db-shell       Open psql shell inside PostgreSQL container
	@echo   make redis-cli      Open redis-cli inside Redis container
	@echo   make kafka-topics   List Kafka topics inside Kafka container
	@echo   make docker-pull    Pull base/service images defined in Docker.yml
	@echo   make docker-build   Build API Docker image
	@echo   make build          Build Spring Boot JAR via Maven Wrapper (skip tests)
	@echo   make test           Run Maven test suite
	@echo   make run            Load .env and run Spring Boot API locally
	@echo   make clean          Clean Maven build artifacts

env-init:
ifeq ($(OS),Windows_NT)
	@if not exist .env (copy .env.example .env && echo Created .env from .env.example) else (echo .env already exists)
else
	@if [ ! -f .env ]; then cp .env.example .env && echo "Created .env from .env.example"; else echo ".env already exists"; fi
endif

up:
	$(COMPOSE) up -d

up-core:
	$(COMPOSE) up -d postgres redis

up-all:
	$(COMPOSE) --profile app up -d --build

up-observability:
	$(COMPOSE) --profile app --profile observability up -d --build

down-observability:
	$(COMPOSE) --profile observability down

up-loadtest:
ifeq ($(OS),Windows_NT)
	powershell -NoProfile -Command "$$env:DOCKER_SPRING_PROFILES_ACTIVE='docker,loadtest'; $$env:MAIL_USERNAME=''; $$env:MAIL_PASSWORD=''; $(COMPOSE) --profile app --profile observability --profile loadtest up -d --build postgres redis kafka prometheus grafana mock-target api"
else
	DOCKER_SPRING_PROFILES_ACTIVE=docker,loadtest MAIL_USERNAME="" MAIL_PASSWORD="" $(COMPOSE) --profile app --profile observability --profile loadtest up -d --build postgres redis kafka prometheus grafana mock-target api
endif

down-loadtest:
	$(COMPOSE) --profile loadtest down

k6-api:
ifeq ($(OS),Windows_NT)
	powershell -NoProfile -ExecutionPolicy Bypass -File k6\run-loadtests.ps1 -Suite api
else
	bash -c "set -a && [ -f .env ] && . ./.env && set +a && if command -v k6 >/dev/null 2>&1; then k6 run k6/api-crud.js; else $(COMPOSE) --profile k6 run --rm --no-deps k6 run /scripts/api-crud.js; fi"
endif

k6-e2e:
ifeq ($(OS),Windows_NT)
	powershell -NoProfile -ExecutionPolicy Bypass -File k6\run-loadtests.ps1 -Suite e2e
else
	bash -c "set -a && [ -f .env ] && . ./.env && set +a && if command -v k6 >/dev/null 2>&1; then k6 run k6/pipeline-e2e.js; else $(COMPOSE) --profile k6 run --rm --no-deps k6 run /scripts/pipeline-e2e.js; fi"
endif

k6-test-all:
ifeq ($(OS),Windows_NT)
	powershell -NoProfile -ExecutionPolicy Bypass -File k6\run-loadtests.ps1 -Suite test-all
else
	bash -c "set -a && [ -f .env ] && . ./.env && set +a && if command -v k6 >/dev/null 2>&1; then k6 run k6/test-all-burst.js; else $(COMPOSE) --profile k6 run --rm --no-deps k6 run /scripts/test-all-burst.js; fi"
endif

k6-all:
ifeq ($(OS),Windows_NT)
	powershell -NoProfile -ExecutionPolicy Bypass -File k6\run-loadtests.ps1 -Suite all
else
	bash -c "set -a && [ -f .env ] && . ./.env && set +a && if command -v k6 >/dev/null 2>&1; then k6 run k6/api-crud.js && k6 run k6/test-all-burst.js && k6 run k6/pipeline-e2e.js; else $(COMPOSE) --profile k6 run --rm --no-deps k6 run /scripts/api-crud.js && $(COMPOSE) --profile k6 run --rm --no-deps k6 run /scripts/test-all-burst.js && $(COMPOSE) --profile k6 run --rm --no-deps k6 run /scripts/pipeline-e2e.js; fi"
endif

prod-config:
	$(COMPOSE_PROD) config -q

prod-up:
	$(COMPOSE_PROD) up -d --build

prod-down:
	$(COMPOSE_PROD) down

prod-ps:
	$(COMPOSE_PROD) ps

ha-config:
	$(COMPOSE_HA) config -q

ha-up:
	$(COMPOSE_HA) up -d --build

ha-down:
	$(COMPOSE_HA) down

kafka-apply-configs:
ifeq ($(OS),Windows_NT)
	$(if $(filter ha,$(KAFKA_MODE)),$(COMPOSE_HA),$(COMPOSE_PROD)) exec -T $(KAFKA_SERVICE) bash -c "tr -d '\r' | bash -s -- --bootstrap-server $(KAFKA_BOOTSTRAP) --mode $(KAFKA_MODE)" < deploy\kafka\apply-topic-configs.sh
else
	$(if $(filter ha,$(KAFKA_MODE)),$(COMPOSE_HA),$(COMPOSE_PROD)) exec -T $(KAFKA_SERVICE) bash -s -- --bootstrap-server $(KAFKA_BOOTSTRAP) --mode $(KAFKA_MODE) < deploy/kafka/apply-topic-configs.sh
endif

backup-db:
ifeq ($(OS),Windows_NT)
	powershell -NoProfile -ExecutionPolicy Bypass -File scripts\backup-postgres-volume.ps1 -ComposeFiles "$(BACKUP_COMPOSE_FILES)"
else
	bash scripts/backup-postgres-volume.sh --compose-files "$(BACKUP_COMPOSE_FILES)"
endif

down:
	$(COMPOSE) --profile app --profile observability --profile loadtest --profile k6 down

down-v:
	$(COMPOSE) --profile app --profile observability --profile loadtest --profile k6 down -v

restart:
	$(COMPOSE) --profile app --profile observability --profile loadtest restart

ps:
	$(COMPOSE) --profile app --profile observability --profile loadtest --profile k6 ps

logs:
	$(COMPOSE) logs -f

logs-postgres:
	$(COMPOSE) logs -f postgres

logs-redis:
	$(COMPOSE) logs -f redis

logs-kafka:
	$(COMPOSE) logs -f kafka

logs-api:
	$(COMPOSE) --profile app logs -f api

db-shell:
	$(COMPOSE) exec postgres sh -c "psql -U $$POSTGRES_USER -d $$POSTGRES_DB"

redis-cli:
	$(COMPOSE) exec redis sh -c "REDISCLI_AUTH=$$REDIS_PASSWORD redis-cli"

kafka-topics:
	$(COMPOSE) exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

docker-pull:
	$(COMPOSE) pull

docker-build:
	$(COMPOSE) --profile app build api

build:
	$(MVNW) clean package -DskipTests

test:
	$(MVNW) test

run:
ifeq ($(OS),Windows_NT)
	powershell -NoProfile -Command "Get-Content .env | Where-Object { $$_ -match '^\s*[^#\s][^=]*=' } | ForEach-Object { $$k,$$v = $$_ -split '=',2; $$v = $$v.Trim().Trim([char]34,[char]39); [Environment]::SetEnvironmentVariable($$k.Trim(), $$v, 'Process') }; .\mvnw.cmd spring-boot:run"
else
	bash -c "set -a && . ./.env && set +a && ./mvnw spring-boot:run"
endif

clean:
	$(MVNW) clean
