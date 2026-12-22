# Monitor URLs — Self-Hosted Observability Stack

> **Status**: **`C-6` CONFIRMED (Option A, `2026-12-07`)** — Self-hosted Prometheus (`v2.55.0`, `15d` TSDB retention) and Grafana (`11.6.0`) via Docker Compose `observability` profile, paired with dual-profile structured ECS JSON logging (`logback-spring.xml`), Docker `json-file` log rotation (`20m x 5`), and versioned Prometheus alerting rules (`alerts.yml`). External/managed hosting & Alertmanager receivers remain deferred to Phase 8 (`C-3`).

## Layout

- `prometheus/prometheus.yml` — Prometheus scrape configuration loading `/etc/prometheus/alerts.yml` and scraping internal management port `:9091` (`monitor-urls-docker` via `api:9091`, `monitor-urls-local` via `host.docker.internal:9091`).
- `prometheus/alerts.yml` — Version-controlled Prometheus alerting rules covering scrape health, scheduler tick lag/expired dispatches, outbox backlog/failures, worker concurrency/timeouts/stale/DLQ, result DLQ, notification failures/DLQ, API p95 latency (`>300ms`) & 5xx rate (`>1%`), HikariCP pending connections, and Kafka consumer lag.
- `grafana/provisioning/datasources/prometheus.yml` — Default Prometheus datasource provisioning (`uid: prometheus`, `http://prometheus:9090`).
- `grafana/provisioning/dashboards/dashboards.yml` — Grafana file dashboard provider pointing at `/var/lib/grafana/dashboards`.
- `grafana/dashboards/monitor-urls-overview.json` — Full Phase 1–6 + bulk `test-all` + API HTTP p95 SLO + Firing Prometheus Alerts (`ALERTS`) overview dashboard.

## Internal Management Port (`:9091`) & Container Healthcheck

Public API port `:8080` keeps JWT authentication enforced on `/actuator/prometheus` and `/actuator/info` (`SecurityConfig.java`). Under `docker` and `local` Spring profiles (`application-docker.properties`, `application-local.properties`), Actuator binds to an internal management port:

- `management.server.port=${MANAGEMENT_SERVER_PORT:9091}`
- `Docker.yml` sets `SPRING_PROFILES_ACTIVE=docker` and `MANAGEMENT_SERVER_PORT=9091` on `api` and **never publishes `9091` to the host**, keeping metrics scraping isolated inside the Docker bridge network (`api:9091`) and host loopback (`host.docker.internal:9091`) without relying on 30-minute expiring JWTs.
- **Standalone Docker note:** `UrlMonitor/Dockerfile` parameterizes `HEALTHCHECK` as `http://localhost:${MANAGEMENT_SERVER_PORT:-8080}/actuator/health`. When running the built image standalone with `-e SPRING_PROFILES_ACTIVE=docker` outside `Docker.yml`, also pass `-e MANAGEMENT_SERVER_PORT=9091` (or `-e MANAGEMENT_SERVER_PORT=8080` if overriding the port) so the container `HEALTHCHECK` probes the active management port.

## Structured Logging & Zero-PII Policy

- `UrlMonitor/src/main/resources/logback-spring.xml` uses Spring Boot `4.2.0`'s built-in `StructuredLogEncoder` (`ecs` JSON format) for `docker`/`prod` profiles (adding `processRole`, `requestId`, `httpMethod`, `httpPath`, and UUID-only `userId`) and human-readable console output for `local`/`test`.
- Logger levels default to `INFO` for `com.example.UrlMonitor` and `WARN` for `org.springframework`, `org.hibernate`, and `org.apache.kafka`.
- `Docker.yml` applies `json-file` log rotation (`max-size: "20m"`, `max-file: "5"`) across all containers.
- `ObservabilityMdcFilter` strips query strings (`getRequestURI()` only), validates `X-Request-Id` (`^[A-Za-z0-9._-]{1,64}$`), and logs opaque UUIDs only—never JWTs, secrets, or email addresses.

## Micrometer Metrics (`com.example.UrlMonitor.observability`)

All custom `monitor.urls.*` meters include a bounded `process_role` tag (`ObservabilityConfig`) and never use high-cardinality tags (`monitorRequestId`, `url`, `executionId`, `userId`, `email`).

- **`SchedulerMetrics`**:
  - `monitor.urls.scheduler.tick.lag.ms` (Gauge) & `monitor.urls.scheduler.tick.lag` (Timer, percentile histogram)
  - `monitor.urls.scheduler.tick.duration` (Timer, percentile histogram)
  - `monitor.urls.scheduler.due.jobs` (Counter)
  - `monitor.urls.scheduler.scheduling.delay` (Timer, percentile histogram)
  - `monitor.urls.scheduler.timing.wheel.entries` (Gauge)
  - `monitor.urls.scheduler.in.flight.dispatches` (Gauge)
  - `monitor.urls.scheduler.kafka.publish.latency` (Timer, percentile histogram, tag `outcome=success|failure`)
  - `monitor.urls.scheduler.dispatch.retries` (Counter, tag `reason=retry|expired`)
  - `monitor.urls.scheduler.config.event.lag.ms` (Gauge) & `monitor.urls.scheduler.config.event.processing.lag` (Timer, percentile histogram)
  - `monitor.urls.scheduler.config.events` (Counter, tag `outcome=applied|ignored_duplicate|ignored_stale|malformed`)
  - `monitor.urls.scheduler.startup.recovery.duration` (Timer)
  - `monitor.urls.scheduler.missed.executions` (Counter, tag `action=recovered|skipped`)
  - `monitor.urls.outbox.backlog` (Gauge)
  - `monitor.urls.outbox.publish` (Counter, tag `outcome=success|failure|retry`)
- **`WorkerMetrics`**:
  - `monitor.urls.worker.active.concurrency` (Gauge)
  - `monitor.urls.worker.request.duration` (Timer, percentile histogram)
  - `monitor.urls.worker.timeouts` (Counter)
  - `monitor.urls.worker.network.errors` (Counter)
  - `monitor.urls.worker.http.responses` (Counter, tag `status_class=1xx|2xx|3xx|4xx|5xx|other`)
  - `monitor.urls.worker.stale.jobs.discarded` (Counter)
  - `monitor.urls.worker.results.published` (Counter, tag `outcome=success|failure`)
  - `monitor.urls.worker.retries` (Counter, tag `outcome=enqueued|exhausted`)
  - `monitor.urls.worker.dlq` (Counter, tag `reason=malformed|retry_exhausted|decrypt_error|other`)
  - `monitor.urls.worker.config.cache` (Counter, tag `outcome=hit|miss|invalidated`)
- **`ResultProcessorMetrics`**:
  - `monitor.urls.result.processing.latency` (Timer, percentile histogram)
  - `monitor.urls.result.inserted` (Counter)
  - `monitor.urls.result.duplicates` (Counter)
  - `monitor.urls.result.out_of_order_skipped` (Counter)
  - `monitor.urls.result.retention.deleted` (Counter)
  - `monitor.urls.result.dlq` (Counter)
  - `monitor.urls.incident.transitions` (Counter, tag `transition=open|resolve`)
  - `monitor.urls.result.notifications` (Counter, tag `outcome=success|failure`)
  - `monitor.urls.result.backlog` (Gauge)
- **`NotificationMetrics`**:
  - `monitor.urls.notification.emails.sent` (Counter)
  - `monitor.urls.notification.delivery.failures` (Counter)
  - `monitor.urls.notification.retries` (Counter)
  - `monitor.urls.notification.dead.letter` (Counter)
  - `monitor.urls.notification.skipped` (Counter)
  - `monitor.urls.notification.delivery.latency` (Timer, percentile histogram)
- **`MonitorTestAllService` (Phase 5.1 Bulk Test-All)**:
  - `monitor.urls.testall.executions` (Counter, tag `outcome=success|partial_failure|empty`)
  - `monitor.urls.testall.duration` (Timer, percentile histogram)
- **Spring Boot, HikariCP & Kafka Clients**:
  - `http_server_requests_seconds_{bucket,count,sum}` (percentiles histogram enabled in `application.properties`)
  - `hikaricp_connections_{active,idle,pending,max}`
  - `kafka_consumer_fetch_manager_records_lag_max`, `kafka_producer_record_send_total`, `kafka_producer_record_error_total` (tagged with bounded `kafka_role` across `scheduler`, `worker`, `worker-retry`, `result`, `notification`, `notification-retry`)

## Prometheus Alert Rules (`prometheus/alerts.yml`)

| Alert | Threshold & Window | Severity |
| --- | --- | --- |
| `MonitorUrlsTargetDown` | `max(up{application="UrlMonitor"}) == 0` for `1m` | `critical` |
| `SchedulerTickLagSloWarning` | Scheduler p95 tick lag `> 250ms` for `2m` | `warning` |
| `SchedulerTickLagCritical` | `monitor_urls_scheduler_tick_lag_ms > 1000` for `1m` | `critical` |
| `SchedulerDispatchExpired` | Expired due check dispatches `> 0` in `5m` for `1m` | `critical` |
| `OutboxBacklogHigh` | `monitor_urls_outbox_backlog > 100` for `2m` | `warning` |
| `OutboxPublishPermanentFailure` | Outbox permanent failures `> 0` in `5m` | `critical` |
| `WorkerConcurrencySaturation` | Active worker concurrency `>= 45` for `1m` | `warning` |
| `WorkerDlqMessages` | `checks.due.dlq` routed messages `> 0` in `5m` | `warning` |
| `WorkerTimeoutRateHigh` | Worker timeout rate `> 1/s` for `2m` | `warning` |
| `WorkerStaleJobsHigh` | Stale job discards `> 1/s` for `2m` | `warning` |
| `ResultProcessorDlqMessages` | `checks.results.dlq` routed messages `> 0` in `5m` | `warning` |
| `NotificationDeliveryFailuresHigh` | Notification delivery failures `> 0` in `5m` for `1m` | `warning` |
| `NotificationDeadLetterMessages` | `notifications.dlq` routed messages `> 0` in `5m` | `critical` |
| `ApiLatencySloBreach` | API HTTP p95 latency `> 300ms` (excluding `/actuator.*`) for `2m` | `warning` |
| `ApiServer5xxRateHigh` | API HTTP 5xx ratio `> 1%` (excluding `/actuator.*`) for `2m` | `critical` |
| `HikariPoolSaturation` | `hikaricp_connections_pending > 0` for `1m` | `warning` |
| `KafkaConsumerLagHigh` | `max by (kafka_role, client_id) (kafka_consumer_fetch_manager_records_lag_max) > 500` for `2m` | `warning` |

## Running the Observability Stack

From `UrlMonitor/`:

```bash
# Start Postgres, Redis, Kafka, containerized API (:8080 public, :9091 internal), Prometheus (:9090), and Grafana (:3000)
docker compose -f Docker.yml --profile app --profile observability up -d --build

# Or run Postgres, Redis, Kafka, Prometheus, and Grafana while running Spring Boot locally with SPRING_PROFILES_ACTIVE=local
docker compose -f Docker.yml --profile observability up -d

# Validate alerts.yml syntax with promtool
docker run --rm -v "${PWD}/observability/prometheus:/etc/prometheus:ro" --entrypoint promtool prom/prometheus:v2.55.0 check rules /etc/prometheus/alerts.yml
```

- **Prometheus:** `http://localhost:9090` (`15d` TSDB retention, `alerts.yml` evaluated every `15s`)
- **Grafana:** `http://localhost:3000` (anonymous access & signup disabled; default credentials from `.env` `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD`)
