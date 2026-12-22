# Monitor URLs

A distributed, fault-tolerant **HTTP/HTTPS endpoint monitoring, incident detection, and uptime telemetry platform** built with **Java 25 / Spring Boot 4.2.0**, **Apache Kafka 3.9.0 (KRaft)**, **PostgreSQL 17**, **Redis 7**, **Prometheus & Grafana**, and a **React 19 / TypeScript / Tailwind CSS v4** console.

Monitor URLs is engineered to showcase production-grade backend systems design—combining deterministic circular timing-wheel scheduling, the Transactional Outbox pattern, multi-role container isolation, SSRF and cryptographic defenses, high-throughput benchmarks, and a full-stack operator interface.

---

## Table of Contents

- [Platform Overview & Domain Model](#platform-overview--domain-model)
- [System Architecture](#system-architecture)
- [Core Features](#core-features)
- [Website Showcase](#website-showcase)
- [Engineering Accomplishments & Benchmarks](#engineering-accomplishments--benchmarks)
- [Security Architecture](#security-architecture)
- [Technology Stack & Codebase Overview](#technology-stack--codebase-overview)

---

## Platform Overview & Domain Model

Unlike simple single-URL pingers, Monitor URLs explicitly models services as a two-level hierarchy so shared service settings stay cleanly separated from per-endpoint schedules and execution telemetry:

- **Parent Monitors (`monitors`)**: Represent a base service URL (for example, `https://api.example.com`) along with optional **shared defaults**—default check interval, default timeout, encrypted default auth/headers (`default_request_config`), and optional synchronized schedule alignment (`sync_schedule_anchor`).
- **Child Endpoints (`monitor_requests`)**: Represent individual HTTP/HTTPS checks attached to a monitor (such as `GET /health` every `60s` or `POST /webhooks` every `180s`), up to a configurable quota per monitor (defaulting to **`20`**). The scheduler schedules individual `monitor_requests` independently so each endpoint keeps its own HTTP method, payload, assertions, failure/recovery thresholds, active status, monotonic config `version`, and `schedule_anchor_at`.

---

## System Architecture

Config mutations, check scheduling, outbound HTTP execution, result aggregation, and alert delivery run through **six independently deployable Spring Boot process roles** connected by PostgreSQL and Apache Kafka:

```mermaid
flowchart LR
    Browser["Operator Browser"] -->|"HTTPS / Reverse Proxy"| UI["React 19 + TypeScript SPA"]
    Browser -->|"/api/v1 REST"| API["API Role (Spring Boot)"]

    API -->|"ACID TX + Outbox"| PG[("PostgreSQL 17 + Flyway")]
    API -->|"60m Verification Tokens"| Redis[("Redis 7")]
    API -.->|"On-Demand Bulk Test-All"| Targets["HTTP/HTTPS Targets"]

    PG -->|"FOR UPDATE SKIP LOCKED"| Outbox["Outbox Publisher Role"]
    Outbox -->|"monitor.config-events"| Kafka[("Apache Kafka 3.9 KRaft")]

    Kafka -->|"Monotonic version > current"| Sched["Single Scheduler Role (3600-Slot Wheel)"]
    Sched -->|"checks.due (execution_id)"| Kafka

    Kafka -->|"Consume / .retry / .dlq"| Worker["Monitoring Workers (SSRF + Async HTTP)"]
    Worker -->|"Guarded Outbound Checks"| Targets
    Worker -->|"checks.results"| Kafka

    Kafka -->|"JDBC Micro-Batch"| Result["Result & Incident Role"]
    Result -->|"Deduplicated Results + State"| PG
    Result -->|"notifications"| Kafka

    Kafka -->|"Alert & Recovery Events"| Notif["Notification Workers (.retry / .dlq)"]
    Notif -->|"INCIDENT_OPENED / RESOLVED"| SMTP["Email Delivery (SMTP / Logger)"]

    Prom["Prometheus :9090"] -->|"Internal :9091 Scrape"| API
    Prom -->|"dns_sd_configs :9091"| Worker
    Grafana["Grafana :3000"] --> Prom
```

### Architectural Guarantees
- **Reliable Config Propagation**: Every monitor/endpoint create, update, pause, or delete writes its `outbox_events` row in the same PostgreSQL transaction (`monitor.config-events` keyed by `monitor_request_id` with monotonic `version` filtering).
- **Drift-Free Scheduling**: The scheduler uses an in-memory **`3,600`-slot circular timing wheel** (`1s` UTC epoch-aligned ticks, rotation counter for long intervals) computing next runs strictly from `t0 + k * interval` (`schedule_anchor_at`) rather than HTTP completion time, paired with `scheduler_checkpoints` bounded recovery and a skip-missed-executions downtime policy.
- **At-Least-Once With Idempotency**: Deterministic `execution_id` UUIDs deduplicate `monitor_request_results` (`ON CONFLICT DO NOTHING`), chronological timestamp checks (`checked_at > last_checked_at`) keep incident counters accurate under out-of-order completions, and PostgreSQL unique constraints (`UNIQUE (incident_id, notification_type)`, `event_id`) prevent duplicate incident emails.

---

## Core Features

- **Dual Authentication & Identity Linking**:
  - **Email + Password**: BCrypt password hashing (`72`-byte bounded), CSPRNG `60`-minute email verification tokens stored atomically in Redis via Lua script, resend verification flow, and **30-minute stateless HS256 JWTs**.
  - **Google OAuth 2.0 (Authorization Code + PKCE)**: `S256` challenge with CSPRNG `state`, backend token exchange via JDK 25 `HttpClient`, RS256 Google ID token verification against cached Google JWKS (`email_verified == true`), and pre-account-takeover protection (linking a verified Google identity onto an unverified local account clears the unverified password hash and revokes pending Redis verification tokens).
- **Multi-Endpoint Management & Shared Defaults**:
  - Atomic inline `endpoints[]` registration/upsert on monitors and bulk `/requests/batch` creation.
  - Inheritable monitor-level defaults with explicit clear flags, non-destructive `"********"` secret preservation across edits, and non-idempotent HTTP method banners (`POST`, `PUT`, `DELETE`, `PATCH`).
- **On-Demand Concurrent Dry-Run (`POST /test-all`)**:
  - Concurrently executes SSRF-guarded checks across all endpoints of a monitor under a bounded `65s` window (`90s` proxy timeout), returning immediate status codes, latency, and error summaries without writing to `monitor_request_results`, `incidents`, or `scheduler_checkpoints`.
- **Assertions & Failure/Recovery Incident State Machine**:
  - Validates expected status codes, `acceptedStatusCodes`, `maxResponseTimeMs`, case-sensitive `bodyContains`, `headerEquals`, and non-ReDoS `jsonPath` rules (`EXISTS`, `EQUALS`, `NOT_EQUALS`, `CONTAINS`) on bodies capped at `1 MB`.
  - Evaluates configurable consecutive `failure_threshold` / `recovery_threshold` counts, maintains lifetime `failure_count`, and triggers `INCIDENT_OPENED` and `INCIDENT_RESOLVED` notifications with non-blocking `notifications.retry` (`10s / 30s / 90s`) and `notifications.dlq`.
- **Telemetry Console & Interactive Charts**:
  - Zero-dependency interactive SVG **Latency Trend** line chart, **Check Status Strip**, **Failure Breakdown by Error Type**, redacted request configuration summaries, UTC date-range/page-size filtering (`size <= 200`), and fleet-wide incident filtering.

---

## Website Showcase

### 1. Authentication — Sign In & Account Creation
Supports both verified **Email + Password** authentication and **Google OAuth 2.0 PKCE** sign-in (`Continue with Google` rendered dynamically from `/api/v1/auth/providers` inside `<form>`).

| Sign In View (`/login`) | Registration View (`/register`) |
|---|---|
| ![Sign In View](./.github/screenshots/01-login.png) | ![Registration View](./.github/screenshots/02-register.png) |

### 2. Fleet Telemetry Console (`/dashboard`)
Provides a high-level summary of monitored services, scheduled endpoint counts, open incidents, live API connectivity status, a real-time **30-minute stateless JWT countdown timer**, configurable auto-refresh polling (`15s` / `30s` / `Paused`), and quick-access monitor cards.

![Fleet Telemetry Console](./.github/screenshots/03-dashboard.png)

### 3. Monitors Fleet & Shared Defaults (`/monitors`)
Displays all parent target services with search and status filters (`All Monitors`, `Active`, `Paused`), per-monitor `N / 20` endpoint quota indicators, inherited defaults summary, and parent pause/resume switches that propagate `effectiveActive` to child checks without resetting individual schedules.

![Monitors Fleet View](./.github/screenshots/04-monitors.png)

### 4. Monitor Detail & Live `Test All` Dry-Run (`/monitors/:monitorId`)
Inspects parent base URL, shared defaults, child endpoints table (showing inheritance badges, UTC anchors, next scheduled run, config version, and expected HTTP targets), batch/single endpoint controls, and on-demand concurrent dry-run testing:

![Monitor Detail View](./.github/screenshots/05-monitor-detail.png)

*Concurrent **Test All Endpoints** dry-run execution returning immediate status and latency without mutating production check history or incident state:*

![Concurrent Bulk Test-All Dry-Run](./.github/screenshots/06-test-all-dry-run.png)

### 5. Endpoint Telemetry & Latency Visualizations (`/monitors/:monitorId/requests/:requestId`)
Visualizes per-endpoint execution history with a custom SVG **Latency Trend** chart, **Check Status Strip** (`% passed`), **Failure Breakdown by Error Type** (`TIMEOUT`, `SSRF_BLOCKED`, `DNS_ERROR`, `TLS_ERROR`, `CONNECT_ERROR`, `RESPONSE_TOO_LARGE`, `STATUS_MISMATCH`, `RESPONSE_TIME_EXCEEDED`, `ASSERTION_FAILED`), redacted config view, and deduplicated `execution_id` audit rows (response bodies are intentionally never stored).

![Endpoint Telemetry and Charts](./.github/screenshots/07-endpoint-telemetry.png)

### 6. Incidents Explorer (`/incidents`)
Tracks open and resolved outages across all monitors or a single monitor, displaying duration, consecutive failure counts, filter tabs (`ALL` / `OPEN` / `RESOLVED`), and an incident detail drawer.

![Incidents Explorer View](./.github/screenshots/08-incidents.png)

---

## Engineering Accomplishments & Benchmarks

All metrics and drills below were measured against the running multi-container system during verification:

### Performance & Latency (`k6` Against `mock-target`)
- **Scheduler Sub-Second Phase Alignment Fix**: Eliminated artificial timing-wheel drift in `SchedulerTickLoop` by aligning ticks to `:015ms` past UTC epoch second boundaries—cutting `scheduler_tick_lag_p95_ms` from **`890–1,050 ms` down to `16.75 ms`** (`>14×` headroom below the `250 ms` SLO).
- **API CRUD (`8 req/s`, `60s`, `3,368` requests)**: `http_req_duration` **`p95 = 29.26 ms`** (`< 300 ms` SLO), **`0.00%`** failure rate, **`100.00%`** check pass rate.
- **20-Endpoint Concurrent `test-all` Burst (`4 req/s`, `30s`)**: `http_req_duration` **`p95 = 35.43 ms`** (`< 5,000 ms` SLO), **`0.00%`** error rate, verified zero row mutations (`totalElements === 0`).
- **End-to-End Pipeline — 1,000 Active Requests (`~16.7 checks/s`)**: End-to-end result persistence lag **`p95 = 1.08 s`** (`< 2.0 s` SLO), scheduler tick lag **`p95 = 16.75 ms`**, `0` HikariCP pending connections, `0` Kafka consumer lag, and `100%` incident open/recovery probe pass.
- **End-to-End Stress Ramp — 3,000 Active Requests (`50 checks/s`)**: End-to-end result lag **`p95 = 1.07 s`**, scheduler tick lag **`p95 = 16.76 ms`**, `0.00%` HTTP error rate; cumulative **`21,815`** outbox events published with **`0`** failures across stress runs.

### High Availability, Fault Tolerance & Operational Hardening
- **Multi-Role Production Topology (`13` Containers)**: Verified `api`, `outbox`, `scheduler` (`1` replica), `worker` (`2` replicas), `result`, `notification`, Nginx `:443` TLS reverse proxy (`proxy_read_timeout 90s`, external `/actuator` blocked with `404`), PostgreSQL, Redis, Kafka, Prometheus (`v2.55.0`), and Grafana (`11.6.0` with `29` panels and `18` alerting rules).
- **3-Broker Kafka KRaft HA Failover (`15` Containers, `RF=3`, `min.insync.replicas=2`, `acks=all`)**: Survived a live `docker kill` on broker `kafka-2` mid-schedule with automatic partition leader failover to surviving brokers (`Isr: 1,3` / `3,1`) and **zero lost checks**.
- **Process Crash & Recovery Drills**:
  - Killed the single `scheduler` container: Prometheus fired `MonitorUrlsInstanceDown`, restarted `scheduler` recovered `scheduler_checkpoints`, skipped downtime intervals per policy, executed the next aligned tick cleanly, and auto-resolved the alert.
  - Killed one `worker` replica: Kafka `monitoring-worker-group` rebalanced all `6` `checks.due` partitions onto the surviving worker with **zero lost checks** (`LAG=0`).
  - Executed deterministic cold-stop PostgreSQL Docker volume archival with SHA-256 checksum & manifest verification.
- **Database Retention & Schema Evolution**: `8` sequential Flyway migrations (`V1`–`V8`), batched `14`-day check result pruning, `90`-day terminal notification log cleanup (`FOR UPDATE SKIP LOCKED` + `notifications.dlq` guard for `>90d` replays), and indefinite incident history retention.

### Automated Test & Build Coverage
- **Backend (`UrlMonitor/`)**: **`35` test suites (`296/296` tests passed)** spanning unit tests, `@WebMvcTest` controller slices, Spring context validation, and live Docker PostgreSQL/Redis/Kafka end-to-end integration tests.
- **Frontend (`Frontend/`)**: **`9` Vitest + MSW suites (`65/65` tests passed)**, zero ESLint errors, strict TypeScript compilation (`tsc -b`), and clean Vite production bundle (`2,584` modules).

---

## Security Architecture

- **SSRF & DNS Rebinding Protection**: `SsrfValidator` performs DNS resolution and IP validation before every check (blocking loopback, private RFC1918, link-local, multicast, and cloud metadata `169.254.169.254` addresses), restricts outbound connections to ports `80`/`443`, and disables HTTP redirects (`HttpClient.Redirect.NEVER`).
- **AES-256-GCM Secret Encryption**: Auth credentials, secret headers (`Authorization`, `Cookie`, `X-Api-Key`), and secret request bodies are stored encrypted in PostgreSQL JSONB envelopes (`{keyVersion, iv, ciphertext}`) with multi-key rotation support and `"********"` UI/API redaction.
- **Network & Container Isolation**: Production Compose binds DB/Redis/Kafka exclusively on an `internal: true` `backend` network, restricts external egress to `api`, `worker`, and `notification`, isolates Actuator/Prometheus on internal port `:9091` (with Spring Boot `4.2.0` child-context port enforcement verified via `SecurityConfig`), and runs Spring containers as non-root `appuser` with `cap_drop: [ALL]`, `read_only: true`, and `no-new-privileges`.
- **Fail-Closed Production Guard & Redaction**: `ProdSecurityValidator` rejects weak/placeholder credentials, non-HTTPS OAuth callbacks, invalid encryption keys, or accidental `loadtest` co-activation in `prod`. Error sanitizers, `toString()` overrides, and `ObservabilityMdcFilter` keep tokens, passwords, and emails out of application logs.

---

## Technology Stack & Codebase Overview

| Component | Stack | Repository Location |
|---|---|---|
| **Backend API & Pipeline** | Java `25`, Spring Boot `4.2.0`, Flyway, `jjwt 0.13.0`, JPA, Kafka | [`UrlMonitor/`](./UrlMonitor) |
| **Web Console** | React `19.3`, TypeScript `~6.0`, Vite `8.4`, Tailwind CSS `4.3`, TanStack Query, React Hook Form + Zod, Radix UI | [`Frontend/`](./Frontend) |
| **Persistence & Broker** | PostgreSQL `17`, Redis `7`, Apache Kafka `3.9.0` (KRaft) | [`UrlMonitor/src/main/resources/db/migration/`](./UrlMonitor/src/main/resources/db/migration) |
| **Observability & Benchmarks** | Prometheus `v2.55.0`, Grafana `11.6.0`, ECS Logging, Grafana `k6` | [`UrlMonitor/observability/`](./UrlMonitor/observability) & [`UrlMonitor/k6/`](./UrlMonitor/k6) |
| **Deployment & Runbooks** | Docker Compose (`prod` & 3-broker `ha`), Nginx TLS, DR scripts | [`UrlMonitor/deploy/`](./UrlMonitor/deploy) & [`UrlMonitor/docs/DEPLOYMENT_AND_DR_RUNBOOK.md`](./UrlMonitor/docs/DEPLOYMENT_AND_DR_RUNBOOK.md) |
