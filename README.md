# Monitor URLs

A distributed, fault-tolerant **HTTP/HTTPS endpoint monitoring, incident detection, and uptime telemetry platform** built with **Java 25 / Spring Boot 4.2.0**, **Apache Kafka 3.9.0 (KRaft)**, **PostgreSQL 17**, **Redis 7**, **Prometheus & Grafana**, and a **React 19 / TypeScript / Vite** operator console.

Monitor URLs cleanly separates parent target services (**Monitors**) from independently scheduled endpoint checks (**Monitor Requests**), encrypts stored secrets with **AES-256-GCM**, enforces **SSRF & DNS-rebinding defenses**, and processes checks through a decoupled event-driven pipeline.

---

## Table of Contents

- [Key Features](#key-features)
- [Architecture](#architecture)
- [Tech Stack](#tech-stack)
- [Repository Structure](#repository-structure)
- [Prerequisites](#prerequisites)
- [Quick Start (Local Development)](#quick-start-local-development)
- [Google OAuth 2.0 Setup](#google-oauth-20-setup)
- [How to Use the Website (User Guide & Screenshots)](#how-to-use-the-website-user-guide--screenshots)
- [Configuration Reference](#configuration-reference)
- [REST API Reference](#rest-api-reference)
- [Testing & Quality Verification](#testing--quality-verification)
- [Observability & Load Testing (`k6`)](#observability--load-testing-k6)
- [Production & HA Deployment](#production--ha-deployment)
- [Security Highlights](#security-highlights)

---

## Key Features

- **Dual Authentication:** Manual email + password registration (BCrypt hashing + 60-minute Redis email verification tokens) and **Google OAuth 2.0 Authorization Code + PKCE** (`S256` challenge, verified Google RS256 ID tokens, automatic verified email status), issuing **30-minute stateless HS256 JWTs**.
- **Monitors vs. Endpoint Checks Hierarchy:**
  - **Monitors (`monitors`)** represent base services (`https://api.example.com`) and optional **shared defaults** (`defaultIntervalSeconds`, `defaultTimeoutMs`, redacted/encrypted `defaultRequestConfig`, and optional `syncScheduleAnchor`).
  - **Monitor Requests (`monitor_requests`)** represent individual endpoint paths (`/health`, `/orders`, etc.) up to a configurable backend quota (`monitor.max-requests-per-monitor`, defaulting to **`20`**), each independently scheduled with its own HTTP method, headers, body, auth (`NONE | BEARER | BASIC | API_KEY`), assertions (`acceptedStatusCodes`, `bodyContains`, `headerEquals`, non-ReDoS `jsonPath`), and failure/recovery thresholds.
- **On-Demand Bulk Dry-Run (`POST /test-all`):** Concurrently validate all endpoints under a monitor in one operation with SSRF protections enabled—without mutating check history, incidents, or scheduler checkpoints.
- **Deterministic Circular Timing Wheel Scheduler:** Single-process `3600`-slot wheel with `1-second` UTC epoch-aligned ticks, rotation counters for intervals > 1 hour, `t0 + k * interval` drift-free scheduling via explicit `schedule_anchor_at`, `scheduler_checkpoints` bounded recovery, and skip-missed-executions downtime semantics.
- **Transactional Outbox Config Propagation:** Config updates and `outbox_events` commit atomically in one PostgreSQL transaction (`FOR UPDATE SKIP LOCKED` polling → `monitor.config-events` keyed by `monitor_request_id`, monotonic `version` filtering).
- **Decoupled At-Least-Once Pipeline:** Isolated `api`, `outbox`, `scheduler`, `worker`, `result`, and `notification` roles deployable together locally (`MONITOR_ROLE=all`) or as hardened separate containers in production.
- **Chronological Incident State Machine & Email Alerts:** Deduplicated `execution_id` persistence, chronological state transitions for out-of-order completions, open/recovery SMTP emails (`INCIDENT_OPENED` / `INCIDENT_RESOLVED`) with non-blocking retries (`notifications.retry` `10s / 30s / 90s`) and DLQ routing (`notifications.dlq`).
- **Observability, Load Testing & Hardening:** Micrometer/Prometheus metrics across all roles (`alerts.yml`, Grafana overview dashboard), dual-profile structured ECS JSON logs, `k6` load benchmarks, 3-broker Kafka KRaft HA overlay, batched DB retention (`14d` results, `90d` terminal notification logs, indefinite incidents), and cold-stop PostgreSQL volume backup scripts.

---

## Architecture

```mermaid
flowchart LR
    User["Operator Browser"] -->|"HTTPS / HTTP :5173 or :443"| Proxy["Nginx / Vite Proxy (/api)"]
    Proxy -->|":8080 REST API"| API["Spring Boot API Role"]
    Proxy -->|"Static SPA"| UI["React 19 + Vite UI"]

    API -->|"ACID TX + Outbox"| PG[("PostgreSQL 17 + Flyway")]
    API -->|"Verification Tokens"| Redis[("Redis 7")]
    API -.->|"POST /test-all Dry-Run"| Target["Target HTTP/HTTPS Services"]

    PG -->|"Poll PENDING rows"| Outbox["Outbox Publisher Role"]
    Outbox -->|"monitor.config-events"| Kafka[("Apache Kafka 3.9 KRaft")]

    Kafka -->|"Config Events"| Sched["Single Scheduler Role (3600s Wheel)"]
    Sched -->|"checks.due"| Kafka

    Kafka -->|"Checks Due / Retry / DLQ"| Worker["Monitoring Workers (SSRF + HttpClient)"]
    Worker -->|"Outbound Checks"| Target
    Worker -->|"checks.results"| Kafka

    Kafka -->|"Batch Results"| Result["Result & Incident Role"]
    Result -->|"Results + Incidents"| PG
    Result -->|"notifications"| Kafka

    Kafka -->|"Alert / Recovery"| Notif["Notification Workers (SMTP + Retry/DLQ)"]
    Notif -->|"Email Alerts"| SMTP["SMTP Server / Logger"]

    Prom["Prometheus :9090"] -->|"Scrape Internal :9091"| API
    Prom -->|"Scrape :9091"| Worker
    Grafana["Grafana :3000"] --> Prom
```

---

## Tech Stack

| Layer | Technologies |
|---|---|
| **Backend (`UrlMonitor/`)** | Java `25`, Spring Boot `4.2.0` (WebMVC, Security, Data JPA, Validation, Kafka, Mail, Actuator), `jjwt 0.13.0`, Flyway (`V1`–`V8`), JDK `java.net.http.HttpClient` |
| **Frontend (`Frontend/`)** | React `19.3`, TypeScript `~6.0`, Vite `8.4`, Tailwind CSS `4.3`, React Router `8.5`, TanStack Query `5.108`, React Hook Form + Zod `4.6`, Radix UI, Lucide Icons, Vitest + MSW + ESLint |
| **Data & Messaging** | PostgreSQL `17` (`17-alpine`), Redis `7` (`7-alpine`), Apache Kafka `3.9.0` (KRaft mode, 9 configured topics across primary, `.retry`, and `.dlq`) |
| **Observability & Benchmarks** | Micrometer + Prometheus `v2.55.0`, Grafana `11.6.0`, ECS structured logging, Grafana `k6` (`api-crud.js`, `test-all-burst.js`, `pipeline-e2e.js`) |
| **Deployment** | Multi-stage Dockerfiles (`eclipse-temurin:25-jre` non-root, `nginx:stable-alpine`), Docker Compose (`Docker.yml`, `Docker.prod.yml`, `Docker.ha.yml`, `frontend`), Nginx TLS ingress |

---

## Repository Structure

```text
URL-Monitor/
├── README.md                              # Central documentation & user guide
├── .github/screenshots/                   # Website screenshots for this guide
├── UrlMonitor/                            # Spring Boot 4 backend & infrastructure
│   ├── src/main/java/com/example/UrlMonitor/
│   │   ├── auth/                          # Registration, Redis verification, JWT, Google OAuth 2.0 PKCE
│   │   ├── common/                        # Role flags, AES encryption, error sanitization, prod validation
│   │   ├── incident/                      # Incident state machine, query services & REST endpoints
│   │   ├── messaging/                     # Kafka topics, partitions/retention config & event contracts
│   │   ├── monitor/                       # Monitor & MonitorRequest CRUD, batch, defaults & test-all
│   │   ├── notification/                  # SMTP/logging email workers, idempotency, retry/DLQ & 90d retention
│   │   ├── observability/                 # Micrometer meters & MDC structured logging filter
│   │   ├── outbox/                        # Transactional outbox polling publisher
│   │   ├── result/                        # Result JDBC micro-batching, retention & checks.results consumer
│   │   ├── scheduler/                     # 3600-slot circular timing wheel & startup checkpoint recovery
│   │   └── worker/                        # SSRF validator, DNS pinning, async HTTP runner & assertions
│   ├── src/main/resources/db/migration/   # Flyway V1__init_schema.sql .. V8__users_google_oauth.sql
│   ├── observability/                     # Prometheus rules/scrape configs & Grafana dashboards
│   ├── deploy/                            # Nginx TLS reverse-proxy config & Kafka topic migration script
│   ├── scripts/                           # PostgreSQL cold-stop raw volume backup scripts
│   ├── docs/DEPLOYMENT_AND_DR_RUNBOOK.md  # Production topology, HA & DR operations runbook
│   ├── k6/                                # API, burst test-all & pipeline E2E load test suite
│   ├── Docker.yml                         # Core Postgres, Redis, Kafka, app, observability & loadtest Compose
│   ├── Docker.prod.yml                    # Hardened 6-role production Compose + TLS reverse proxy
│   ├── Docker.ha.yml                      # 3-broker Apache Kafka KRaft HA overlay (RF=3, minISR=2)
│   ├── Makefile                           # Cross-platform developer & operations runner
│   └── pom.xml                            # Maven build configuration
└── Frontend/                              # React 19 + TypeScript + Vite web application
    ├── src/api/                           # Typed API clients (auth, monitors, monitorRequests, incidents, results)
    ├── src/components/                    # Auth GoogleSignInButton, Monitor/Request drawers, Redacted config editor, SVG charts
    ├── src/context/                       # Stateless 30-min JWT AuthContext & global PollingContext
    ├── src/lib/                           # apiClient, Zod SSRF/config validators, schedule helpers, PKCE Google helper
    ├── src/pages/                         # Login, Register, VerifyEmail, GoogleCallback, Dashboard, Monitors, Detail, Incidents
    ├── src/test/                          # Vitest + MSW test suite covering auth, OAuth, CRUD, redaction & charts
    ├── nginx.conf                         # Production SPA fallback + 90s /api reverse proxy
    ├── Dockerfile                         # Multi-stage Node 24 + Nginx Alpine image
    └── docker-compose.frontend.yml        # Standalone Frontend container Compose overlay
```

---

## Prerequisites

- **Java 25 JDK** (Maven Wrapper `mvnw` / `mvnw.cmd` is included in `UrlMonitor/`)
- **Node.js 20+** and `npm` (for `Frontend/`)
- **Docker & Docker Compose** (PostgreSQL 17, Redis 7, Apache Kafka 3.9 KRaft)
- Optional: **GNU Make** (targets inside `UrlMonitor/Makefile`), **`k6`** (or uses `grafana/k6` Docker image fallback)

---

## Quick Start (Local Development)

### 1. Start Core Infrastructure & Configure Environment

Create `UrlMonitor/.env` from `UrlMonitor/.env.example` and replace all `replace_with_*` placeholders:

```powershell
# From repo root
cd UrlMonitor
copy .env.example .env
```

Key required values in `UrlMonitor/.env`:
- `POSTGRES_PASSWORD`, `REDIS_PASSWORD`
- `JWT_SECRET`: random key **at least 32 bytes** (e.g., `openssl rand -base64 48`)
- `APP_ENCRYPTION_KEYS`: versioned AES-256-GCM 32-byte Base64 key, e.g. `1:<base64-32-byte-key>` (generate with `openssl rand -base64 32`) paired with `APP_ENCRYPTION_ACTIVE_KEY_VERSION=1`

Start PostgreSQL, Redis, and Kafka:

```powershell
docker compose -f Docker.yml up -d
# Or with Make: make up
```

### 2. Run the Backend API & Pipeline (`http://localhost:8080`)

Run with all roles enabled (`MONITOR_ROLE=all`, the default) loading `UrlMonitor/.env`:

```powershell
# Windows PowerShell (from UrlMonitor/)
Get-Content .env | Where-Object { $_ -match '^\s*[^#\s][^=]*=' } | ForEach-Object {
  $k, $v = $_ -split '=', 2
  [Environment]::SetEnvironmentVariable($k.Trim(), $v.Trim().Trim('"', "'"), 'Process')
}
.\mvnw.cmd spring-boot:run
```

```bash
# macOS / Linux (from UrlMonitor/)
set -a && . ./.env && set +a
./mvnw spring-boot:run
```

> Or run everything in Docker (`make up-all` inside `UrlMonitor/`). Flyway automatically applies `V1`–`V8` on startup.

### 3. Run the Frontend Web App (`http://localhost:5173`)

Create `Frontend/.env` from `Frontend/.env.example` if overriding defaults (the defaults already proxy `/api` to `http://localhost:8080` with a 90s timeout matching `M-1` bulk dry-runs):

```bash
cd Frontend
npm install        # Windows PowerShell/cmd: npm.cmd install
npm run dev        # Windows: npm.cmd run dev -> http://localhost:5173
```

---

## Google OAuth 2.0 Setup

Monitor URLs supports optional **Google OAuth 2.0 Authorization Code + PKCE** (`S256` code challenge + CSPRNG `state` stored single-use in `sessionStorage`). The frontend fetches provider status dynamically from `GET /api/v1/auth/providers` and automatically hides the **Continue with Google** button when Google OAuth is disabled.

No JWT is ever placed in URL query strings or fragments: Google redirects to `/auth/google/callback`, and the frontend swaps `{ code, redirectUri, codeVerifier }` via `POST /api/v1/auth/google` for a standard 30-minute JWT session. When a user signs in via Google, the backend verifies Google's signed `email_verified: true` claim and marks the account verified immediately—no separate email verification token is required.

### 1. Create a Google Cloud Console Web OAuth Client

1. Open [Google Cloud Console](https://console.cloud.google.com/) and create or select a project.
2. Configure the **OAuth consent screen** (External or Internal) with `openid`, `email`, and `profile` scopes.
3. Go to **APIs & Services → Credentials → Create Credentials → OAuth client ID**.
4. Select **Application type: Web application**.
5. Add **Authorized JavaScript origins**:
   - Local development: `http://localhost:5173`
   - Production: `https://<your-domain>`
6. Add **Authorized redirect URIs** *(exact string match required)*:
   - Local Vite dev server: `http://localhost:5173/auth/google/callback`
   - Local backend origin: `http://localhost:8080/auth/google/callback`
   - Production HTTPS: `https://<your-domain>/auth/google/callback`
7. Copy the generated **Client ID** and **Client Secret**.

### 2. Enable in `UrlMonitor/.env`

```dotenv
GOOGLE_OAUTH_ENABLED=true
GOOGLE_CLIENT_ID=<your-google-oauth-web-client-id>
GOOGLE_CLIENT_SECRET=<your-google-oauth-client-secret>
GOOGLE_OAUTH_ALLOWED_REDIRECT_URIS=http://localhost:5173/auth/google/callback,http://localhost:8080/auth/google/callback
```

- **`GOOGLE_CLIENT_SECRET` stays strictly on the backend.** Never commit real credentials or put them in any `VITE_*` frontend variable.
- Under `SPRING_PROFILES_ACTIVE=prod`, `ProdSecurityValidator` fails fast at startup if `GOOGLE_OAUTH_ENABLED=true` is combined with blank/placeholder credentials or non-`https://` redirect URIs.
- Leaving `GOOGLE_OAUTH_ENABLED=false` (the default) disables Google OAuth cleanly (`POST /api/v1/auth/google` returns `503`) and hides the Google Sign-In button in the UI.

---

## How to Use the Website (User Guide & Screenshots)

### Step 1 — Sign In or Create an Account (`/login`, `/register`, `/verify-email`)

1. Open `http://localhost:5173/login`.
2. **Option A — Manual Email & Password:**
   - Click **Create Account** (`/register`), enter an email address and password (8 to 72 UTF-8 bytes; live byte counter displayed), and submit.
   - Copy the verification token from your email (or backend logs when SMTP is unconfigured) and open `/verify-email` to activate your account (`60`-minute token TTL), or request a fresh link from `/resend-verification`.
   - Return to `/login` and sign in with your verified credentials.
3. **Option B — Continue with Google:**
   - Click **Continue with Google** directly inside the Sign In or Create Account form (visible whenever `GOOGLE_OAUTH_ENABLED=true` on the backend).
   - Authorize in Google; Monitor URLs verifies your Google identity, marks your email verified automatically, and starts your session at `/dashboard`.

| Sign In Form (`/login`) | Create Account Form (`/register`) |
|---|---|
| ![Sign In Page](./.github/screenshots/01-login.png) | ![Create Account Page](./.github/screenshots/02-register.png) |

---

### Step 2 — Fleet Overview & Session Controls (`/dashboard`)

After signing in, `/dashboard` displays the **Telemetry Console**:
- **Top Status Bar:** Shows real-time **API Connectivity**, the **30-minute stateless JWT countdown timer** (`Session MM:SS` — stateless sessions do not auto-renew; re-authenticate when prompted), auto-refresh polling interval selector (`15s`, `30s`, or `Paused`), and **Sign Out**.
- **Summary Metrics:** Active Monitors, Active Scheduled Checks, Open Incidents count, and quick navigation cards into any monitor.

![Telemetry Dashboard](./.github/screenshots/03-dashboard.png)

---

### Step 3 — Create & Manage Monitors (`/monitors`)

Open **Monitors** from the left sidebar to view, search, filter (`All Monitors`, `Active`, `Paused`), toggle active state, edit, or delete services:
1. Click **`+ Create Monitor`**.
2. Enter a **Monitor Name** and **Base Target URL** (`http://` or `https://` public host — loopback, private LAN, link-local, and cloud metadata IPs are blocked for SSRF protection).
3. Optionally configure **Monitor Shared Defaults** (`Default Interval >= 60s`, `Default Timeout ms`, `Sync Schedule Anchor`, and shared redacted `headers` / `auth`).
4. Optionally add **inline Endpoints** directly during creation (`GET /health`, `POST /webhook`, etc.) up to the per-monitor cap (`20` by default).
5. Toggling a parent monitor's active switch propagates `effectiveActive` to child endpoints in Kafka without overwriting each child's own schedule anchor or active preference.

![Monitors Fleet Page](./.github/screenshots/04-monitors.png)

---

### Step 4 — Inspect Endpoints & Run Bulk `Test All` (`/monitors/:monitorId`)

Click **Inspect Monitor** on any monitor card to open its command page:
- **Shared Defaults Panel:** View inherited interval, timeout, sync-anchor timestamp, and redacted default configuration.
- **Add Single or Batch Endpoints:** Use **Add Endpoint** for full HTTP customization (method, relative `path`, headers with auto-secret detection for `Authorization`/`Cookie`/`X-Api-Key`, up to 64 KB body, `BEARER`/`BASIC`/`API_KEY` auth, expected status/latency, status-code sets, `bodyContains`, `headerEquals`, `jsonPath` assertions, and failure/recovery thresholds) or **Batch Add Endpoints** to register multiple paths at once. Previously saved secrets appear as `"********"` placeholders and are preserved safely unless overwritten. Non-idempotent methods (`POST`, `PUT`, `DELETE`, `PATCH`) display an explicit safety banner.
- **Test All Endpoints (`POST /test-all`):** Toggle **Include Inactive Endpoints** if needed and click **Test All Endpoints** to fire SSRF-guarded HTTP checks concurrently right now and inspect live status codes, latencies, and errors as an ephemeral dry-run.

![Monitor Detail Page](./.github/screenshots/05-monitor-detail.png)

*Live dry-run output after clicking **Test All Endpoints**:*

![Bulk Test All Dry-Run Results](./.github/screenshots/06-test-all-dry-run.png)

---

### Step 5 — Inspect Endpoint Charts & Execution History (`/monitors/:monitorId/requests/:requestId`)

Click the waveform telemetry icon on any endpoint row to inspect its historical checks:
- View scheduling state (`Schedule Anchor (UTC)`, `Estimated Next Run`, config `version`, inheritance badges, expected status/latency cap, and failure/recovery thresholds).
- Filter check history by **UTC ISO-8601 `From` / `To`** timestamps and page size (`25`, `50`, `100`, or `200`).
- Analyze the **Latency Trend** line chart, **Check Status Strip** (`% passed`), **Failure Breakdown by Error Type** (`TIMEOUT`, `SSRF_BLOCKED`, `DNS_ERROR`, `TLS_ERROR`, `CONNECT_ERROR`, `RESPONSE_TOO_LARGE`, `STATUS_MISMATCH`, `RESPONSE_TIME_EXCEEDED`, `ASSERTION_FAILED`), and individual check rows with deterministic `Execution ID`s.
- Raw HTTP response bodies are never stored or displayed (`R-6`).

![Endpoint Telemetry & Execution History](./.github/screenshots/07-endpoint-telemetry.png)

---

### Step 6 — Investigate Incidents (`/incidents`)

Open **Incidents** in the sidebar (or the **Monitor Incidents** tab on a Monitor Detail page):
- Filter by **`ALL`**, **`OPEN`**, or **`RESOLVED`** incidents and narrow by **Monitor Scope**.
- Click any incident row to open the Incident Detail Drawer showing failure counts, timestamps, duration, and status.
- When an incident opens (`failure_threshold` reached) or resolves (`recovery_threshold` reached), background **Notification Workers** automatically send outage and recovery alert emails to verified user accounts.

![Incidents Explorer](./.github/screenshots/08-incidents.png)

---

## Configuration Reference

All backend defaults live in `UrlMonitor/src/main/resources/application.properties` and override cleanly via `UrlMonitor/.env`:

| Variable | Default | Purpose |
|---|---|---|
| `SPRING_PROFILES_ACTIVE` | `local` | Spring profiles (`local`, `docker`, `prod`, `loadtest`) |
| `MONITOR_ROLE` | `all` | Process role (`all`, `api`, `outbox`, `scheduler`, `worker`, `result`, `notification`) |
| `SERVER_PORT` | `8080` | HTTP API port |
| `MANAGEMENT_SERVER_PORT` | `9091` | Internal Actuator/Prometheus port (never exposed publicly in Docker/prod) |
| `POSTGRES_HOST` / `POSTGRES_PORT` / `POSTGRES_DB` | `localhost` / `5432` / `monitor_urls` | PostgreSQL connection (local `Docker.yml` maps `:5432` unless overridden) |
| `REDIS_HOST` / `REDIS_PORT` / `REDIS_PASSWORD` | `localhost` / `6379` / — | Redis verification token store |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka KRaft bootstrap servers |
| `JWT_SECRET` / `JWT_EXPIRATION_SECONDS` | — / `1800` | HS256 signing key (`>= 32` bytes) and 30-min JWT TTL |
| `EMAIL_VERIFICATION_TTL_SECONDS` | `3600` | Redis email verification token TTL (`60` min) |
| `APP_ENCRYPTION_KEYS` / `APP_ENCRYPTION_ACTIVE_KEY_VERSION` | — / `1` | Versioned `<ver>:<base64-32B-key>` map for AES-256-GCM secret encryption |
| `MAIL_HOST` / `MAIL_PORT` / `MAIL_USERNAME` / `MAIL_PASSWORD` | `smtp.gmail.com` / `587` | Optional SMTP server (falls back to safe non-SMTP logging if blank) |
| `GOOGLE_OAUTH_ENABLED` / `GOOGLE_CLIENT_ID` / `GOOGLE_CLIENT_SECRET` | `false` / blank | Optional Google OAuth 2.0 PKCE authentication |
| `GOOGLE_OAUTH_ALLOWED_REDIRECT_URIS` | `http://localhost:5173/auth/google/callback,...` | Exact-match callback URI allowlist (`https://` enforced in `prod`) |
| `MAX_REQUESTS_PER_MONITOR` | `20` | Backend-enforced endpoint cap per monitor |
| `NOTIFICATION_RETENTION_DAYS` | `90` | Terminal `notification_logs` retention window (raw results default `14d`) |

Frontend variables (`Frontend/.env`):
- `VITE_API_BASE_URL=""` (same-origin `/api` proxy)
- `VITE_MAX_REQUESTS_PER_MONITOR=20` (mirrors backend cap for UI quota display)
- `FRONTEND_PORT=5173` (host port for `Frontend/docker-compose.frontend.yml`)

---

## REST API Reference

Base path: `/api/v1` (JWT `Authorization: Bearer <token>` required on all endpoints outside `/api/v1/auth/**`):

| Domain | Endpoints | Notes |
|---|---|---|
| **Auth & OAuth** | `POST /auth/register`, `POST /auth/verify-email`, `GET /auth/verify-email`, `POST /auth/resend-verification`, `POST /auth/login`, `GET /auth/providers`, `POST /auth/google` | Stateless 30-min JWT; `/auth/providers` hides secrets; `/auth/google` returns `503` when disabled |
| **Monitors** | `POST /monitors`, `GET /monitors`, `GET /monitors/{monitorId}`, `PUT /monitors/{monitorId}`, `DELETE /monitors/{monitorId}`, `POST /monitors/{monitorId}/test-all` | Supports inline `endpoints[]`, monitor defaults upsert, and synchronous `test-all` dry-runs |
| **Monitor Requests** | `POST /monitors/{monitorId}/requests`, `POST /monitors/{monitorId}/requests/batch`, `GET /monitors/{monitorId}/requests`, `GET /monitors/{monitorId}/requests/{requestId}`, `PUT /monitors/{monitorId}/requests/{requestId}`, `DELETE /monitors/{monitorId}/requests/{requestId}` | Enforces configurable endpoint quota; redacts secrets as `"********"` |
| **Incidents & Results** | `GET /monitors/{monitorId}/incidents`, `GET /incidents/{incidentId}`, `GET /monitors/{monitorId}/requests/{requestId}/results` | Supports `resolved`, `requestId`, UTC `from`/`to`, and `page`/`size` (`size <= 200`) pagination |

---

## Testing & Quality Verification

### Backend (`UrlMonitor/`)

> Integration tests require Docker PostgreSQL, Redis, and Kafka running cleanly on the configured ports (`Docker.yml`).

```powershell
cd UrlMonitor

# Unit + controller tests only
.\mvnw.cmd -Dtest=AuthTests,GoogleOAuthTests,ProdSecurityValidatorTests,KafkaContractsTest,ObservabilityTests test

# Full backend unit + live Docker integration test suite & executable JAR build
.\mvnw.cmd clean test
.\mvnw.cmd package -DskipTests
```

### Frontend (`Frontend/`)

```powershell
cd Frontend
npm.cmd run lint      # ESLint check
npm.cmd run build     # TypeScript strict check (tsc -b) + Vite production bundle
npm.cmd test          # Vitest + MSW test suites (mocked API flows, redaction, Google OAuth & charts)
```

---

## Observability & Load Testing (`k6`)

### Prometheus & Grafana (`observability` profile)

```bash
cd UrlMonitor
make up-observability
```

- **Prometheus:** `http://localhost:9090` (15d retention, scrapes internal `:9091/actuator/prometheus`, alert rules in `UrlMonitor/observability/prometheus/alerts.yml`)
- **Grafana:** `http://localhost:3000` (auto-provisioned datasource + overview dashboard covering scheduler tick lag, outbox backlog, worker concurrency/timeouts, result batching, notifications, HikariCP, and API p95 SLOs)

Detailed metrics reference: [`UrlMonitor/observability/README.md`](./UrlMonitor/observability/README.md).

### `k6` Performance Benchmarks (`loadtest` profile)

Runs an isolated Nginx `mock-target:8089` allowed **only** under `SPRING_PROFILES_ACTIVE=docker,loadtest` (with SMTP credentials blanked so no real emails are sent):

```powershell
cd UrlMonitor
make up-loadtest
make k6-all          # Runs api-crud.js -> test-all-burst.js -> pipeline-e2e.js (1,000 endpoints)
```

Detailed SLOs & bottleneck tuning: [`UrlMonitor/k6/README.md`](./UrlMonitor/k6/README.md).

---

## Production & HA Deployment

Production overlays run six separated non-root container roles (`api`, `outbox`, `scheduler` single instance, `worker` ×2+, `result`, `notification`) behind an Nginx TLS reverse proxy (`reverse-proxy.conf`, `90s` read timeout for `/test-all`, `/actuator` blocked externally):

```bash
cd UrlMonitor

# Single-broker production multi-role stack (Docker.yml + Docker.prod.yml)
make prod-config
make prod-up

# 3-broker Apache Kafka KRaft HA overlay (RF=3, minISR=2; Docker.ha.yml)
make ha-config
make ha-up

# Apply Kafka topic partition / tiered retention configs (24h checks / 7d config+notifs / 30d DLQs)
make kafka-apply-configs

# Cold-stop PostgreSQL raw Docker volume backup (co-back up APP_ENCRYPTION_KEYS externally!)
make backup-db
```

Also build/run the standalone Frontend container via Nginx (`http://localhost:5173`):

```bash
docker compose -f Frontend/docker-compose.frontend.yml up -d --build
```

Full operations, backup/DR, and scaling guide: [`UrlMonitor/docs/DEPLOYMENT_AND_DR_RUNBOOK.md`](./UrlMonitor/docs/DEPLOYMENT_AND_DR_RUNBOOK.md).

---

## Security Highlights

- **SSRF & DNS Rebinding Defense:** `SsrfValidator` resolves and validates target IPs before every outbound check (`api` `/test-all` and `worker`), blocking loopback, private RFC1918, link-local, multicast, cloud metadata (`169.254.169.254`), non-`80`/`443` ports, and HTTP redirects (`Redirect.NEVER`).
- **Encrypted Secret Configs:** Bearer tokens, Basic credentials, API keys, secret headers (`Authorization`, `Cookie`, `X-Api-Key`), and secret request bodies are encrypted at rest with versioned **AES-256-GCM** envelopes (`{keyVersion, iv, ciphertext}`). API responses redact secrets as `"********"`, and edit forms preserve existing ciphertexts automatically unless replaced.
- **Google OAuth Hardening:** PKCE `S256` + CSPRNG `state`, exact allowlisted redirect URIs (HTTPS mandatory in `prod`), signature/issuer/audience/`email_verified == true` enforcement, pre-account-takeover mitigation (clearing unverified password hashes and revoking pending Redis tokens on link), constant-time dummy-BCrypt rejection on Google-only manual password attempts, and redacted logs (`toString()` & MDC filters never log secrets, raw tokens, or PII).
- **Fail-Fast Prod Startup Checks:** `ProdSecurityValidator` refuses startup under `prod`/`production` if placeholders, short JWT keys, missing AES keys, insecure Google OAuth configs, or `loadtest` profile co-activation exist.
