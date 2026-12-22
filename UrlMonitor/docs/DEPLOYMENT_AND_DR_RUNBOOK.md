# Monitor URLs — Production Deployment, Kafka & Disaster Recovery Runbook

> **Confirmed Phase 8 Baseline:** `C-3` (multi-role Docker Compose production profile), `C-4 / K-8` (self-hosted Apache Kafka `3.9.0` KRaft with drop-in Managed Kafka externalization), `C-5 / K-2` (3-broker KRaft HA overlay), `C-2` (`3/6/6/3` default & `12/12` scale-up tier), `K-9` (`cleanup.policy=delete`, `24h / 7d / 30d`), `C-7` Option B (raw `postgres_data` Docker volume archives only), `C-8` Option A (`14d` results / `90d` terminal `notification_logs` / indefinite `incidents`), and `08-01` Option A operational choices (`1A`, `2A`, `3A`, `4A`).

---

## 1. Multi-Role Production Topology (`C-3`, `AGENTS.md` #2 Rule 6)

Production runs six independently deployable Spring Boot role containers from the shared artifact (`UrlMonitor/Dockerfile`) via `MONITOR_ROLE` and Compose overlay `UrlMonitor/Docker.yml` + `UrlMonitor/Docker.prod.yml` (no Kubernetes):

| Service | `MONITOR_ROLE` | Replicas | Networks | Responsibility |
| --- | --- | --- | --- | --- |
| `api` | `api` | `1+` | `backend`, `egress`, `edge` | Public REST API (`:8080` internal to `edge`), auth, monitor/request CRUD, and `POST /api/v1/monitors/{id}/test-all` dry-run (`M-1`) |
| `outbox` | `outbox` | `1` | `backend` | Polls `outbox_events` (`PENDING`), publishes `monitor.config-events` via `schedulerKafkaTemplate`, prunes `PUBLISHED > 7d` |
| `scheduler` | `scheduler` | **`1` (strict `S-1`)** | `backend` | Single-process 3600-slot UTC timing wheel (`S-1`), `scheduler_checkpoints` cursor (`S-5`), dispatches `checks.due` |
| `worker` | `worker` | `2+` (`WORKER_REPLICAS`) | `backend`, `egress` | Consumes `checks.due` / `checks.due.retry`, executes SSRF-guarded outbound HTTP checks, decrypts `APP_ENCRYPTION_KEYS`, publishes `checks.results` |
| `result` | `result` | `1+` | `backend` | Micro-batches `checks.results`, advances chronological incident state (`R-1`), sweeps `incident_notification_outbox`, runs `ResultRetentionJob` |
| `notification` | `notification` | `1+` | `backend`, `egress` | Consumes `notifications` / `notifications.retry`, sends SMTP alerts/recoveries (`N-1`–`N-7`), runs `NotificationRetentionJob` (`90d` `C-8`) |
| `reverse-proxy` | — (`nginx:1.27-alpine`) | `1` | `edge` | Terminates TLS `:443`, redirects `:80 -> :443`, enforces `proxy_read_timeout 90s`, blocks all `/actuator` routes |
| `prometheus` / `grafana` | — | `1` | `backend`, `loopback` | Loopback-only (`127.0.0.1:9090`, `127.0.0.1:3000`) via dedicated non-internal `loopback` bridge (never on `edge` or `reverse-proxy`), scraping `:9091` across all 6 roles via `observability/prometheus/prometheus.prod.yml` |

### Network Isolation, `M-1` Egress & TLS Proxy (`3A`)

- **`backend` (`internal: true`):** Isolates `postgres`, `redis`, `kafka` (`kafka-1..3` in HA), `outbox`, `scheduler`, `result`, `prometheus`, and `grafana` with zero host port bindings on DB/Redis/Kafka (`ports: !reset []` in `Docker.prod.yml`). `prometheus` and `grafana` also attach to the non-internal `loopback` bridge so Docker Engine publishes `127.0.0.1:9090` / `127.0.0.1:3000` locally while keeping both isolated from `edge` and `reverse-proxy`.
- **`egress` (outbound bridge):** Attached strictly to `api` (required for `M-1` `POST /api/v1/monitors/{id}/test-all` outbound TCP `80`/`443`), `worker` (outbound target checks), and `notification` (outbound SMTP `587` per `N-1`).
- **Reverse Proxy (`UrlMonitor/deploy/nginx/reverse-proxy.conf`):**
  - Redirects HTTP `:80` to HTTPS `:443` (customize `server_name localhost;` to your production FQDN) and terminates TLS (`fullchain.pem` / `privkey.pem`) with HSTS and ECDHE+AEAD ciphers.
  - Sets `proxy_read_timeout 90s;` and `proxy_send_timeout 90s;` (`AGENTS.md` #2 rule 6 `M-1`: accommodates `monitor.test-all.overall-timeout-ms=65000`) and uses Docker DNS `resolver 127.0.0.11` for dynamic `api` upstream resolution.
  - Passes `Host`, `X-Real-IP`, `X-Forwarded-For`, `X-Forwarded-Proto`, and `X-Request-Id` (`ObservabilityMdcFilter`). `application-prod.properties` enables `server.forward-headers-strategy=framework`.
  - Returns `404` on all `/actuator` routes.
- **Internal `:9091` Actuator Isolation:** `application-prod.properties` sets `management.server.port=${MANAGEMENT_SERVER_PORT:9091}` and `management.health.mail.enabled=false` (so internal roles without SMTP egress pass Docker `HEALTHCHECK`). Port `9091` is never published on the host or proxied externally.

### Hardened Container Posture & Graceful Shutdown (`3A`)

- **Container Hardening:** Spring role services run as non-root `USER appuser` with `cap_drop: [ALL]`, `security_opt: ["no-new-privileges:true"]`, `read_only: true`, `/tmp` `tmpfs` (`noexec,nosuid,size=64m`), `json-file` log rotation (`20m x 5`), and CPU/RAM `deploy.resources.limits`. Root-entrypoint infrastructure containers (`postgres`, `redis`, `reverse-proxy`) retain only minimal required entrypoint capabilities (`CHOWN`, `DAC_OVERRIDE`, `FOWNER`, `SETUID`, `SETGID`, plus `NET_BIND_SERVICE` on `reverse-proxy`).
- **Graceful Shutdown Drain:** `application.properties` configures `server.shutdown=graceful`, `spring.lifecycle.timeout-per-shutdown-phase=${SHUTDOWN_TIMEOUT:30s}`, and `spring.task.scheduling.shutdown.await-termination=true` (`25s`), paired with `stop_grace_period: ${STOP_GRACE_PERIOD:-35s}` in `Docker.prod.yml`.
- **Lifecycle Ordering:** `SchedulerStartupRecovery` stops at `SmartLifecycle` phase `Integer.MAX_VALUE` (stopping tick loop, config consumer, and flushing `scheduler_checkpoints`), while `WorkerLifecycle`, `ResultLifecycle`, and `NotificationLifecycle` stop Kafka listener containers cleanly at `Integer.MAX_VALUE - 1` before `DataSource` and Kafka clients close. In-flight Kafka messages exceeding the `30s` shutdown window are safely redelivered upon consumer restart via `AckMode.MANUAL_IMMEDIATE` and idempotent storage/claims.

### Operating Multi-Role Compose

```bash
cd UrlMonitor
make prod-config   # Validate merged Docker.yml + Docker.prod.yml
make prod-up       # Build and start all 6 roles, DB/Redis/Kafka, reverse-proxy, Prometheus, Grafana
make prod-ps       # Inspect role container status and healthchecks
make prod-down     # Stop production stack cleanly
```

---

## 2. Observability & Multi-Role Telemetry (`C-6`, `4A`)

- **Multi-Role Scrape Config (`UrlMonitor/observability/prometheus/prometheus.prod.yml`):** Scrapes `/actuator/prometheus` on internal `:9091` for singleton roles (`monitor-urls-api`, `monitor-urls-outbox`, `monitor-urls-scheduler`, `monitor-urls-result`, `monitor-urls-notification`) and uses Docker Compose DNS `A`-record discovery (`dns_sd_configs` on `names: ["worker"]`, `port: 9091`, `refresh_interval: 15s`) with `relabel_configs` injecting `application=UrlMonitor`, `environment=prod`, `role=worker`.
- **Alert Rules (`UrlMonitor/observability/prometheus/alerts.yml`):**
  - `MonitorUrlsTargetDown`: `max(up{application="UrlMonitor"}) == 0` (`for: 1m`, `critical`) — fires on total cluster scrape outage.
  - `MonitorUrlsInstanceDown` (`4A`): `up{application="UrlMonitor"} == 0` (`for: 1m`, `critical`) — fires immediately if any individual role container (`scheduler`, `outbox`, `result`, `notification`, `api`, or a single `worker` replica) goes down.
- **Outbox Kafka Role Tag (`4A`):** `OutboxPublisher` injects the primary `KafkaTemplate` (`schedulerKafkaTemplate`), so its Kafka producer metrics emit `kafka_role="scheduler"`. When reading Kafka producer metrics on `MONITOR_ROLE=outbox`, filter by `process_role="outbox"` / `job="monitor-urls-outbox"` alongside `kafka_role="scheduler"`.
- **Dashboard Scoping (`UrlMonitor/observability/grafana/dashboards/monitor-urls-overview.json`):** Per-instance panels (`id: 4` Outbox Backlog, `id: 6` Worker Active Concurrency, `id: 15` HikariCP Pool, `id: 17` JVM Heap `sum by (id, process_role, instance)`) disambiguate series with `[{{process_role}} / {{instance}}]`.

---

## 3. Secrets & Encryption Key Management (`D-JSONB`, `A-JWT`, `3A`)

- **Production Secret Delivery (`3A`):** Store secrets in root-owned `.env` (`chmod 600 .env`, owned by root/service account, never committed to Git). `application-prod.properties` also imports `optional:configtree:/run/secrets/` for environments mounting secret files.
- **Startup Fail-Fast Guard (`ProdSecurityValidator`):** Active on `@Profile("prod | production")`:
  - Rejects co-activation with `loadtest` (`IllegalStateException` alongside `LoadtestTargetAllowlist`).
  - Rejects blank or `replace_with_*` `POSTGRES_PASSWORD`, `REDIS_PASSWORD`, and `JWT_SECRET`.
  - Enforces `JWT_SECRET` `>= 32` bytes (raw UTF-8 or `base64:` prefix).
  - Enforces non-blank `APP_ENCRYPTION_KEYS` (`<version>:<base64-32-byte-key>`) containing `APP_ENCRYPTION_ACTIVE_KEY_VERSION` without echoing secret values in error messages.
- **`APP_ENCRYPTION_KEYS` Rotation (`D-JSONB`):**
  1. Generate a new 32-byte Base64 AES-256-GCM key (`openssl rand -base64 32`).
  2. Append `,2:<new-base64-key>` to `APP_ENCRYPTION_KEYS` while **retaining version `1`** so existing `monitor_requests.request_config` and `monitors.default_request_config` ciphertexts remain readable.
  3. Set `APP_ENCRYPTION_ACTIVE_KEY_VERSION=2` and roll `api` + `worker` containers (`Scheduler`, `Outbox`, `Result`, and `Notification` do not decrypt secrets).
  4. Immediately update the offline encrypted `APP_ENCRYPTION_KEYS` backup before retiring any old key version.

---

## 4. Kafka Topology, Retention & Scaling (`C-2`, `C-4/K-8`, `C-5/K-2`, `K-9`)

### Self-Hosted 3-Broker KRaft HA (`Docker.ha.yml`, `C-5 / K-2`)

```bash
cd UrlMonitor
make ha-config   # Validate Docker.yml + Docker.prod.yml + Docker.ha.yml
make ha-up       # Start 3-broker KRaft cluster (kafka-1, kafka-2, kafka-3) + multi-role stack
```

- **Settings:** `HA_KAFKA_TOPIC_REPLICATION_FACTOR=3`, `HA_KAFKA_MIN_INSYNC_REPLICAS=2`, `acks=all` (`K-3`), `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=3`, `KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=3`, `KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=2`.
- **Single-Host Fault Boundary Disclaimer:** Running `kafka-1`, `kafka-2`, and `kafka-3` on a single Docker host tolerates **individual broker process crashes and rolling broker restarts** with zero data loss (`RF=3`, `min.insync.replicas=2`). It does **not** survive host OS failure, host power loss, or shared disk corruption; true node fault tolerance requires deploying brokers on separate physical/VM hosts.

### Managed Kafka Drop-In Switch (`C-4 / K-8`)

`SchedulerKafkaConfig`, `WorkerKafkaConfig`, `ResultKafkaConfig`, and `NotificationKafkaConfig` merge Spring Boot's `KafkaProperties` before applying role guarantees. Switch to Managed Kafka (e.g., AWS MSK / Confluent Cloud) via environment configuration only:

```env
KAFKA_BOOTSTRAP_SERVERS=broker1.example.com:9092,broker2.example.com:9092
KAFKA_TOPIC_REPLICATION_FACTOR=3
KAFKA_MIN_INSYNC_REPLICAS=2
SPRING_KAFKA_SECURITY_PROTOCOL=SASL_SSL
SPRING_KAFKA_PROPERTIES_SASL_MECHANISM=SCRAM-SHA-512
SPRING_KAFKA_PROPERTIES_SASL_JAAS_CONFIG=org.apache.kafka.common.security.scram.ScramLoginModule required username="..." password="...";
```

### Topic Retention & Pre-Existing Volumes (`K-9`, `4A`)

`KafkaTopicConfig` configures `cleanup.policy=delete` with time-based `retention.ms` (no fixed `retention.bytes` cap per `4A`):

| Tier | Topics | Default Retention (`K-9`) | Default Partitions (`K-1` / `C-2`) |
| --- | --- | --- | --- |
| High-volume checks/results | `checks.due`, `checks.due.retry`, `checks.results` | `24h` (`86400000` ms) | `6`, `3`, `6` |
| Config & notifications | `monitor.config-events`, `notifications`, `notifications.retry` | `7d` (`604800000` ms) | `3`, `3`, `3` |
| Dead-letter queues | `checks.due.dlq`, `checks.results.dlq`, `notifications.dlq` | `30d` (`2592000000` ms) | `3`, `3`, `3` |

`KafkaAdmin` / `NewTopic` beans only create missing topics. On persistent `kafka_data` volumes created before retention or ISR changes, apply configs idempotently:

```bash
cd UrlMonitor
docker compose -f Docker.yml -f Docker.prod.yml exec -T kafka \
  bash -s -- --bootstrap-server kafka:29092 --mode dev < deploy/kafka/apply-topic-configs.sh
# For 3-broker HA:
docker compose -f Docker.yml -f Docker.prod.yml -f Docker.ha.yml exec -T kafka-1 \
  bash -s -- --bootstrap-server kafka-1:29092 --mode ha < deploy/kafka/apply-topic-configs.sh
```

### Partition Scale-Up Tier (`C-2` `3/6/6/3` -> `12/12` at `>= 10,000` Requests)

1. **Quiesce Writers First (`K-7` Warning):** Increasing partitions changes `murmur2(monitor_request_id) % partitionCount`, which breaks per-request partition ordering while in-flight records span old and new partition counts. Stop `scheduler` (and pause `worker` drain until `checks.due` / `checks.results` lag reaches `0`) before altering partitions.
2. **Alter Partitions:** Run `apply-topic-configs.sh --scale-12` (or set `KAFKA_PARTITIONS_CHECKS_DUE=12` and `KAFKA_PARTITIONS_CHECKS_RESULTS=12` on fresh clusters).
3. **Retry Concurrency Note:** Keep `checks.due.retry` and `notifications.retry` at `3` partitions unless `WorkerKafkaConfig` (`KafkaTopics.CHECKS_DUE_RETRY_PARTITIONS`) and `NotificationKafkaConfig` (`KafkaTopics.NOTIFICATIONS_RETRY_PARTITIONS`) retry listener concurrency are increased in code to match.

### Consumer Outage `> 24h` / `> 7d` Recovery

- **`checks.due` / `checks.results` (`24h` retention):** Records older than `24h` expire on the broker. Restarting `worker` / `result` skips expired checks; `W-4` staleness discards any remaining checks older than `min(60s, intervalSeconds)`.
- **`monitor.config-events` (`7d` retention):** If `scheduler` is offline longer than `7d`, committed consumer offsets may fall behind the broker's earliest available offset. On startup, `SchedulerStartupRecovery` (`S-4`) captures Kafka `endOffsets`, loads the authoritative `REPEATABLE READ` PostgreSQL snapshot of all active/inactive `monitor_requests`, and seeks cleanly to current offsets—reconciling all missed config events without gaps.

---

## 5. `C-7` Option B Raw Volume Backup & Manual Disaster Recovery (`1A`)

> **Policy (`C-7` Option B):** Backups use **raw `postgres_data` Docker volume tar archives ONLY**. Logical SQL dump/restore tools, WAL archiving, and automated restore verification are excluded by owner decision (`docs/STAGE_STATUS.md`).

### Confirmed Operational Parameters (`1A`)

| Parameter | Confirmed Value |
| --- | --- |
| **Consistency Mode** | `cold-stop` maintenance window (default): stops writer roles (`api`, `outbox`, `scheduler`, `worker`, `result`, `notification`) then `postgres` before read-only `alpine:3.21` `tar -czf` |
| **Schedule** | Daily at **`02:00 UTC`** via host cron / Windows Task Scheduler |
| **Retention** | **`7` daily** archives + **`4` weekly** archives on off-host encrypted storage |
| **RPO / RTO Targets** | **`RPO <= 24h`**, **`RTO <= 30m`** |
| **Key Co-Backup (`D-JSONB`)** | External encrypted co-backup of **`APP_ENCRYPTION_KEYS`** and **`APP_ENCRYPTION_ACTIVE_KEY_VERSION`** (in `.env` / secret vault) alongside every `postgres_data` archive |

> **Physical Corruption Warning (`snapshot` mode):** Copying or tarring a running, mutating PostgreSQL data directory captures fractured pages and inconsistent WAL state, corrupting the database. Use `--mode snapshot` / `-ConsistencyMode snapshot` **exclusively** against a pre-frozen atomic storage-layer snapshot (`LVM`, `ZFS`, or cloud `EBS` snapshot) passed via `--volume` / `-VolumeName`.

### Taking a Backup

```bash
# Linux / macOS (from UrlMonitor/)
./scripts/backup-postgres-volume.sh --mode cold-stop --compose-files Docker.yml,Docker.prod.yml
```

```powershell
# Windows PowerShell (from UrlMonitor/)
.\scripts\backup-postgres-volume.ps1 -ConsistencyMode cold-stop -ComposeFiles Docker.yml,Docker.prod.yml
# Or via Makefile:
make backup-db
```

Outputs in `BACKUP_OUTPUT_DIR` (`./backups/`):
- `postgres-data-cold-stop-<UTC>.tar.gz` — raw `postgres_data` volume archive
- `postgres-data-cold-stop-<UTC>.tar.gz.sha256` — SHA-256 digest
- `postgres-data-cold-stop-<UTC>.tar.gz.manifest.txt` — metadata + `APP_ENCRYPTION_ACTIVE_KEY_VERSION` reminder (never raw key material)

Copy all three files **plus** the externally encrypted `APP_ENCRYPTION_KEYS` bundle to off-host storage.

### Manual Cluster-Level Volume Restore Procedure

Raw volume backups restore at the **entire PostgreSQL cluster level** only (no single-table restore):

1. **Verify Checksum:**
   ```bash
   cd /path/to/backups
   sha256sum -c postgres-data-cold-stop-<UTC>.tar.gz.sha256
   ```
2. **Restore Matching Encryption Keys (`D-JSONB`):** Ensure `.env` (or secret store) on the target host contains the exact `APP_ENCRYPTION_KEYS` versions and `APP_ENCRYPTION_ACTIVE_KEY_VERSION` matching `.manifest.txt`.
3. **Stop All Roles and `postgres`:**
   ```bash
   cd UrlMonitor
   docker compose -f Docker.yml -f Docker.prod.yml stop api outbox scheduler worker result notification postgres
   ```
4. **Inspect Target Volume Name & Replace Contents:**
   ```bash
   VOLUME_NAME=$(docker inspect -f '{{range .Mounts}}{{if eq .Destination "/var/lib/postgresql/data"}}{{.Name}}{{end}}{{end}}' monitor-urls-postgres)
   docker run --rm \
     -v "${VOLUME_NAME}:/target" \
     -v "/path/to/backups:/backup:ro" \
     alpine:3.21 \
     sh -c 'rm -rf /target/* /target/.[!.]* /target/..?* && tar -xzf "/backup/postgres-data-cold-stop-<UTC>.tar.gz" -C /target'
   ```
5. **Start `postgres` First & Verify Readiness:**
   ```bash
   docker compose -f Docker.yml -f Docker.prod.yml start postgres
   docker compose -f Docker.yml -f Docker.prod.yml exec postgres pg_isready -U "${POSTGRES_USER:-monitor_user}" -d "${POSTGRES_DB:-monitor_urls}"
   ```
6. **Start Application Roles & Verify Health:**
   ```bash
   docker compose -f Docker.yml -f Docker.prod.yml start outbox scheduler worker result notification api reverse-proxy
   docker compose -f Docker.yml -f Docker.prod.yml ps
   ```
   *(If restored from an atomic block `snapshot`, PostgreSQL performs automatic WAL crash recovery when `postgres` starts.)*

---

## 6. `C-8` Option A Database Retention & Partitioning Threshold (`2A`)

### Automated Batched `DELETE` Jobs (`FOR UPDATE SKIP LOCKED`)

| Job | Role | Table(s) | Default Retention | Index Used |
| --- | --- | --- | --- | --- |
| `OutboxPublisher` | `outbox` | `outbox_events` (`status = 'PUBLISHED'`) | `7d` (`monitor.outbox.retention-days`) | `idx_outbox_published_at` (`V1`) |
| `ResultRetentionJob` | `result` | `monitor_request_results`, `incident_notification_outbox` | `14d` results (`R-4`), `7d` outbox | `idx_monitor_request_results_checked_at`, `idx_incident_notification_outbox_published_at` (`V3`) |
| `NotificationRetentionJob` | `notification` | `notification_logs` (`SENT`, `SKIPPED`, `DEAD_LETTER`) | `90d` (`NOTIFICATION_RETENTION_DAYS`) | `idx_notification_logs_terminal_retention` (`V7`) |
| *(Retained indefinitely)* | — | `incidents` | Indefinite (`C-8` Option A) | — |

- `NotificationRetentionJob` never deletes `PENDING` or `FAILED_RETRYABLE` rows and never mutates `incidents`.

### `> 90d` Replay Guard & `30d < 90d` Invariant (`2A`)

Because `incidents` are retained indefinitely while `notification_logs` (`V6` uniqueness rows) are pruned after `90d`, two safeguards prevent duplicate emails from stale events:
1. **Retention Invariant:** Kafka `notifications.dlq` retention (`30d` per `K-9`) MUST remain strictly less than `monitor.notification.retention-days` (`90d` per `C-8`).
2. **Age Guard (`2A`):** `NotificationService` checks `event.occurredAt()` against `clock.instant().minus(Duration.ofDays(retentionDays))` before claiming delivery, rejecting `> 90d` stale replays without emailing.

### PostgreSQL Range-Partitioning Evaluation Threshold (`C-8` Option A)

Batched `DELETE` on `monitor_request_results` suffices for the `C-1` baseline (`1,000` active requests at `60s` ≈ `1.44M` rows/day ≈ `~20.2M` rows at `14d`). Evaluate migrating `monitor_request_results` to weekly/monthly PostgreSQL native range partitioning (dropping expired partitions with `DROP TABLE` instead of `DELETE` + `VACUUM`) when **any** of these thresholds are reached:
- Live table size exceeds **`100M` rows** or **`50 GB`** on disk (`~7,000+` active checks/min at `14d` retention).
- `ResultRetentionJob` daily pruning falls behind daily insert volume (`50 batches × 1000 rows/hour` ceiling) or triggers sustained `HikariPoolSaturation` / autovacuum I/O contention.
