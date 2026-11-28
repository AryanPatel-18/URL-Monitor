# Monitor URLs — Developer Task Runner
# Run from inside UrlMonitor/ (works on Windows cmd.exe and Unix shells).

ifeq ($(OS),Windows_NT)
  SHELL := cmd.exe
  MVNW := .\mvnw.cmd
else
  MVNW := ./mvnw
endif

COMPOSE := docker compose -f Docker.yml

.DEFAULT_GOAL := help

.PHONY: help env-init up up-core up-all down down-v restart ps logs logs-postgres logs-redis logs-kafka logs-api db-shell redis-cli kafka-topics docker-pull docker-build build test run clean

help:
	@echo Monitor URLs - Available Make Targets:
	@echo   make env-init       Copy .env.example to .env if .env does not exist
	@echo   make up             Start PostgreSQL, Redis, and Kafka containers
	@echo   make up-core        Start only PostgreSQL and Redis (Phase 1 minimal infra)
	@echo   make up-all         Build and start PostgreSQL, Redis, Kafka, and API containers
	@echo   make down           Stop all containers
	@echo   make down-v         Stop all containers and remove volumes
	@echo   make restart        Restart all running containers
	@echo   make ps             Show status of compose services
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

down:
	$(COMPOSE) --profile app down

down-v:
	$(COMPOSE) --profile app down -v

restart:
	$(COMPOSE) --profile app restart

ps:
	$(COMPOSE) --profile app ps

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
