# Monitor URLs — Local Observability Scaffold

> **Status**: Local/development base scaffold (`Phase 2`, Wave 1). Production Prometheus/Grafana hosting and topology (`C-6` in `docs/STAGE_STATUS.md`) remain **OPEN** and unapproved until Phases 7–8.

## Layout

- `prometheus/prometheus.yml` — Prometheus scrape configuration targeting Spring Boot Actuator's `/actuator/prometheus` endpoint (`host.docker.internal:8080` for local dev).
- `grafana/provisioning/datasources/prometheus.yml` — Default Prometheus datasource provisioning (`uid: prometheus`, `http://prometheus:9090`).
- `grafana/provisioning/dashboards/dashboards.yml` — Grafana file dashboard provider pointing at `/var/lib/grafana/dashboards`.
- `grafana/dashboards/monitor-urls-overview.json` — Starter overview dashboard covering `monitor_urls_*` Micrometer metrics plus Spring Boot HTTP, JVM, HikariCP, and Kafka metrics.

## Micrometer Metrics (`com.example.UrlMonitor.observability`)

All custom metrics include a bounded `process_role` tag (`ObservabilityConfig`) and avoid high-cardinality labels (`monitorRequestId`, `url`, `executionId` are never used as tags).

- **`SchedulerMetrics`**:
  - `monitor.urls.scheduler.tick.lag.ms` (Gauge) & `monitor.urls.scheduler.tick.lag` (Timer)
  - `monitor.urls.scheduler.due.jobs` (Counter)
  - `monitor.urls.scheduler.scheduling.delay` (Timer)
  - `monitor.urls.scheduler.timing.wheel.entries` (Gauge)
  - `monitor.urls.scheduler.config.event.lag.ms` (Gauge) & `monitor.urls.scheduler.config.event.processing.lag` (Timer)
  - `monitor.urls.outbox.backlog` (Gauge)
  - `monitor.urls.outbox.publish` (Counter, tag `outcome=success|failure|retry`)
- **`WorkerMetrics`**:
  - `monitor.urls.worker.active.concurrency` (Gauge)
  - `monitor.urls.worker.request.duration` (Timer)
  - `monitor.urls.worker.timeouts` (Counter)
  - `monitor.urls.worker.network.errors` (Counter)
  - `monitor.urls.worker.http.responses` (Counter, tag `status_class=1xx|2xx|3xx|4xx|5xx|other`)
  - `monitor.urls.worker.stale.jobs.discarded` (Counter)
- **`ResultProcessorMetrics`**:
  - `monitor.urls.result.processing.latency` (Timer)
  - `monitor.urls.result.inserted` (Counter)
  - `monitor.urls.result.duplicates` (Counter)
  - `monitor.urls.incident.transitions` (Counter, tag `transition=open|resolve`)
  - `monitor.urls.result.backlog` (Gauge)
- **`NotificationMetrics`**:
  - `monitor.urls.notification.emails.sent` (Counter)
  - `monitor.urls.notification.delivery.failures` (Counter)
  - `monitor.urls.notification.retries` (Counter)
  - `monitor.urls.notification.dead.letter` (Counter)
  - `monitor.urls.notification.delivery.latency` (Timer)

## Local Usage Notes (Phase 7/8 Wiring)

When wiring Prometheus and Grafana into local Docker Compose in Phase 7/8:
1. Mount `UrlMonitor/observability/prometheus/prometheus.yml` to `/etc/prometheus/prometheus.yml`.
2. Mount `UrlMonitor/observability/grafana/provisioning` to `/etc/grafana/provisioning`.
3. Mount `UrlMonitor/observability/grafana/dashboards` to `/var/lib/grafana/dashboards`.
4. Confirm the Spring Boot app exposes `/actuator/prometheus` (already configured in `application.properties`).
