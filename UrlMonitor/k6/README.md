# Monitor URLs — k6 Load Testing Suite (`PERF-01` & `C-1`)

> **Status:** `C-1` (`1,000` active `monitor_requests` at `60s` = `~16.7 checks/s` + `50–100 checks/s` stress ramp) and `PERF-01` (multi-pipeline k6 suite against isolated `mock-target:8089`) **CONFIRMED (`2026-12-07`)**.

## Safety & Isolation Guarantees

1. **Fail-Closed SSRF Guard (`loadtest` profile):** Production/default/local/docker/test profiles keep `LoadtestTargetAllowlist.denyAll()`. Only when Spring activates `loadtest` (`DOCKER_SPRING_PROFILES_ACTIVE=docker,loadtest`) is `http://mock-target:8089` permitted by `SsrfValidator`; loopback (`127.0.0.1`), cloud metadata (`169.254.169.254`), `postgres:5432`, `redis:6379`, and `kafka:29092` remain strictly blocked.
2. **SMTP Mail Isolation:** `UrlMonitor/src/main/resources/application-loadtest.properties` literally blanks `spring.mail.host=`, `spring.mail.username=`, and `spring.mail.password=` and disables `management.health.mail.enabled=false`. Even when `.env` contains real `MAIL_*` credentials (and empty PowerShell env vars do not override Docker Compose `env_file: .env`), `loadtest` forces `LoggingEmailSender` and `LoggingEmailVerificationSender` so outage bursts never send external SMTP emails.
3. **Zero External Target Hits:** All k6 monitors point exclusively to `http://mock-target:8089` (`nginx:1.27-alpine` under Compose `profiles: ["loadtest"]`).
4. **Ephemeral Credentials & Teardown:** `run-loadtests.ps1` generates a unique `loadtest-<guid>@loadtest.local` user per run, verifies it in PostgreSQL, and deletes both seeded monitors (`teardown()`) and the synthetic user unless `-KeepMonitors` is specified.

## Prerequisites

- Docker Desktop / Docker Compose (`UrlMonitor/.env` initialized from `UrlMonitor/.env.example`)
- `k6` CLI (`choco install k6` on Windows) — or omit for automatic `grafana/k6:0.55.0` Docker fallback

## Suites & SLO Thresholds

| Script | Scope | Workload | SLO Thresholds |
| --- | --- | --- | --- |
| `k6/api-crud.js` | Auth + Monitor/Request CRUD + Incidents/Results queries | `8 req/s` `constant-arrival-rate` (`60s` default) | `http_req_duration p(95) < 300ms`, `http_req_failed < 1%`, `checks > 99%` |
| `k6/test-all-burst.js` | Concurrent `POST /api/v1/monitors/{id}/test-all` on 20-endpoint monitors | `4 req/s` `constant-arrival-rate` (`30s` default) | `http_req_duration p(95) < 5000ms`, `http_req_failed < 1%`, `M-1` `totalElements === 0` |
| `k6/pipeline-e2e.js` | `C-1` `50` monitors × `20` endpoints = `1,000` active requests (`60s` interval, `~16.7 checks/s`, staggered over `60s`) + `/ok` -> `/fail` -> `/ok` outage/recovery probe + Prometheus tick lag sampler + optional `STRESS=true` (`150`–`300` monitors = `50–100 checks/s`) | `setupTimeout: 480s`, `teardownTimeout: 180s`, `150s` steady sampling | `e2e_result_lag_ms p(95) < 2000ms`, `scheduler_tick_lag_p95_ms p(95) < 250ms`, `incident_probe_success == 1`, `http_req_failed < 1%` |

## Running Load Tests

### Windows (PowerShell / `make`)

From `UrlMonitor/`:

```powershell
# 1. Start core infra, observability (Prometheus :9090, Grafana :3000), mock-target:8089, and loadtest API
make up-loadtest

# 2. Run the full sequential PERF-01 suite (api-crud -> test-all-burst -> pipeline-e2e)
make k6-all

# Or invoke the orchestrator directly with flags:
powershell -NoProfile -ExecutionPolicy Bypass -File .\k6\run-loadtests.ps1 -Suite api
powershell -NoProfile -ExecutionPolicy Bypass -File .\k6\run-loadtests.ps1 -Suite test-all -SkipComposeUp
powershell -NoProfile -ExecutionPolicy Bypass -File .\k6\run-loadtests.ps1 -Suite e2e -SkipComposeUp
powershell -NoProfile -ExecutionPolicy Bypass -File .\k6\run-loadtests.ps1 -Suite e2e -Stress -SkipComposeUp
```

### Unix / Docker `k6`

```bash
cd UrlMonitor
make up-loadtest
# Provide K6_ACCESS_TOKEN (or K6_EMAIL + K6_PASSWORD) for direct k6 invocations:
make k6-api
make k6-test-all
make k6-e2e
```

## Staggered Seeding (`schedule_anchor_at` Wheel Spread)

In `pipeline-e2e.js`, `setup()` paces monitor creation across `STAGGER_WINDOW_SECONDS` (default `60s`, i.e., `~1.2s` per monitor for `50` monitors). Because `MonitorRequestService` sets `schedule_anchor_at = now` on creation, pacing spreads the `1,000` endpoints evenly across all `60` timing-wheel slots instead of clustering every check onto tick `0`.

## Bottleneck Tuning Playbook

If stress runs (`STRESS=true`, `50–100 checks/s`) surface saturation in Grafana (`http://localhost:3000`) or Prometheus alerts (`http://localhost:9090/alerts`):

| Symptom / Metric | Tuning Lever (`application.properties` / env var) | Default | Notes |
| --- | --- | --- | --- |
| `hikaricp_connections_pending > 0` (`HikariPoolSaturation`) | `SPRING_DATASOURCE_HIKARI_MAXIMUM_POOL_SIZE` | `10` (Hikari default) | Increase to `20–30` when API + Worker + Result threads contend for DB connections under `50–100 checks/s`; keep below Postgres `max_connections`. |
| Worker saturation / `checks.due` Kafka lag | `WORKER_MAX_CONCURRENCY` | `50` | Raise (`100–200`) when outbound HTTP I/O concurrency is the bottleneck and CPU/FD headroom allows. |
| Single-host queue buildup against `mock-target` | `WORKER_MAX_PER_HOST` | `10` | For `mock-target` stress (`1,000+` reqs to one host), raise `WORKER_MAX_PER_HOST` (e.g., `50–100`); keep conservative in production (`W-3`). |
| Bulk `POST /test-all` throttling on 20-endpoint host | `MONITOR_TEST_ALL_MAX_PER_HOST` | `10` | Controls per-host concurrency inside `MonitorTestAllService`; increase cautiously if single-host burst latency exceeds p95 budget. |
| `checks.results` Kafka lag / slow DB writes | `RESULT_BATCH_SIZE` & `RESULT_CONCURRENCY` | `100` / `3` | Increase `RESULT_CONCURRENCY` (up to `checks.results` partition count `6`) and tune `RESULT_BATCH_SIZE` (`100–250`) to flush larger JDBC batches. |
| Scheduler tick lag > 250ms (`SchedulerTickLagSloWarning`) | `SCHEDULER_SEND_TIMEOUT_MS` & staggered anchors | `5000` | Check Kafka broker ack latency (`monitor_urls_scheduler_kafka_publish_latency_seconds_bucket`) and verify checks are not clustered on a single wheel tick. |
