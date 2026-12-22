#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
URL_MONITOR_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
ENV_FILE="${URL_MONITOR_DIR}/.env"

CONSISTENCY_MODE="cold-stop"
OUTPUT_DIR=""
COMPOSE_FILES="Docker.yml,Docker.prod.yml"
VOLUME_NAME=""
POSTGRES_CONTAINER="monitor-urls-postgres"

usage() {
  cat <<'EOF'
Usage: backup-postgres-volume.sh [OPTIONS]

Raw PostgreSQL Docker volume archive helper (C-7 Option B).

Options:
  --mode <cold-stop|snapshot>   Consistency mode (default: cold-stop)
  --output-dir <dir>            Backup output directory (default: BACKUP_OUTPUT_DIR or ./backups)
  --compose-files <csv>         Comma-separated Compose files (default: Docker.yml,Docker.prod.yml)
  --volume <name>               Explicit Docker volume name (required in snapshot mode)
  --postgres-container <name>   PostgreSQL container name (default: monitor-urls-postgres)
  -h, --help                    Show this help message
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --mode)
      if [[ $# -lt 2 ]]; then
        echo "ERROR: --mode requires an argument" >&2
        exit 2
      fi
      CONSISTENCY_MODE="$2"
      shift 2
      ;;
    --output-dir)
      if [[ $# -lt 2 ]]; then
        echo "ERROR: --output-dir requires an argument" >&2
        exit 2
      fi
      OUTPUT_DIR="$2"
      shift 2
      ;;
    --compose-files)
      if [[ $# -lt 2 ]]; then
        echo "ERROR: --compose-files requires an argument" >&2
        exit 2
      fi
      COMPOSE_FILES="$2"
      shift 2
      ;;
    --volume)
      if [[ $# -lt 2 ]]; then
        echo "ERROR: --volume requires an argument" >&2
        exit 2
      fi
      VOLUME_NAME="$2"
      shift 2
      ;;
    --postgres-container)
      if [[ $# -lt 2 ]]; then
        echo "ERROR: --postgres-container requires an argument" >&2
        exit 2
      fi
      POSTGRES_CONTAINER="$2"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "Unknown argument: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

if [[ "${CONSISTENCY_MODE}" != "cold-stop" && "${CONSISTENCY_MODE}" != "snapshot" ]]; then
  echo "Invalid --mode '${CONSISTENCY_MODE}'. Must be 'cold-stop' or 'snapshot'." >&2
  exit 2
fi

read_dotenv_value() {
  local key="$1"
  if [[ ! -f "${ENV_FILE}" ]]; then
    return 0
  fi
  local line
  line="$(grep -E "^[[:space:]]*${key}=" "${ENV_FILE}" | tail -n 1 || true)"
  if [[ -z "${line}" ]]; then
    return 0
  fi
  local val="${line#*=}"
  val="${val%$'\r'}"
  val="${val#\"}"
  val="${val%\"}"
  val="${val#\'}"
  val="${val%\'}"
  printf '%s' "${val}"
}

ACTIVE_KEY_VERSION="${APP_ENCRYPTION_ACTIVE_KEY_VERSION:-$(read_dotenv_value APP_ENCRYPTION_ACTIVE_KEY_VERSION)}"
if [[ -z "${ACTIVE_KEY_VERSION}" ]]; then
  ACTIVE_KEY_VERSION="1"
fi

PG_USER="${POSTGRES_USER:-$(read_dotenv_value POSTGRES_USER)}"
if [[ -z "${PG_USER}" ]]; then
  PG_USER="monitor_user"
fi

PG_DB="${POSTGRES_DB:-$(read_dotenv_value POSTGRES_DB)}"
if [[ -z "${PG_DB}" ]]; then
  PG_DB="monitor_urls"
fi

if [[ -z "${OUTPUT_DIR}" ]]; then
  DOTENV_BACKUP_DIR="$(read_dotenv_value BACKUP_OUTPUT_DIR)"
  if [[ -n "${DOTENV_BACKUP_DIR}" ]]; then
    if [[ "${DOTENV_BACKUP_DIR}" = /* ]]; then
      OUTPUT_DIR="${DOTENV_BACKUP_DIR}"
    else
      OUTPUT_DIR="${URL_MONITOR_DIR}/${DOTENV_BACKUP_DIR}"
    fi
  else
    OUTPUT_DIR="${URL_MONITOR_DIR}/backups"
  fi
fi

mkdir -p "${OUTPUT_DIR}"
RESOLVED_OUTPUT_DIR="$(cd "${OUTPUT_DIR}" && pwd)"

COMPOSE_ARGS=()
build_compose_args() {
  IFS=',' read -r -a raw_files <<< "${COMPOSE_FILES}"
  for entry in "${raw_files[@]}"; do
    local trimmed
    trimmed="$(echo "${entry}" | xargs)"
    if [[ -z "${trimmed}" ]]; then
      continue
    fi
    local full_path
    if [[ "${trimmed}" = /* ]]; then
      full_path="${trimmed}"
    else
      full_path="${URL_MONITOR_DIR}/${trimmed}"
    fi
    if [[ ! -f "${full_path}" ]]; then
      echo "Compose file not found: ${full_path}" >&2
      exit 1
    fi
    COMPOSE_ARGS+=("-f" "${full_path}")
  done
  if [[ ${#COMPOSE_ARGS[@]} -eq 0 ]]; then
    echo "At least one Docker Compose file must be specified." >&2
    exit 1
  fi
}

resolve_postgres_volume() {
  if [[ -n "${VOLUME_NAME}" ]]; then
    if ! docker volume inspect "${VOLUME_NAME}" >/dev/null 2>&1; then
      echo "Specified Docker volume '${VOLUME_NAME}' was not found." >&2
      exit 1
    fi
    printf '%s' "${VOLUME_NAME}"
    return 0
  fi

  local mounted
  mounted="$(docker inspect -f '{{range .Mounts}}{{if eq .Destination "/var/lib/postgresql/data"}}{{.Name}}{{end}}{{end}}' "${POSTGRES_CONTAINER}" 2>/dev/null || true)"
  mounted="$(echo "${mounted}" | xargs)"
  if [[ -n "${mounted}" ]]; then
    printf '%s' "${mounted}"
    return 0
  fi

  local candidates=()
  while IFS= read -r vol; do
    if [[ "${vol}" == "postgres_data" || "${vol}" == *_postgres_data ]]; then
      candidates+=("${vol}")
    fi
  done < <(docker volume ls --format '{{.Name}}')

  if [[ ${#candidates[@]} -eq 1 ]]; then
    printf '%s' "${candidates[0]}"
    return 0
  elif [[ ${#candidates[@]} -gt 1 ]]; then
    echo "Multiple postgres_data volumes found (${candidates[*]}). Pass --volume explicitly." >&2
    exit 1
  fi

  echo "Could not resolve PostgreSQL volume from '${POSTGRES_CONTAINER}' or Docker volumes. Pass --volume explicitly." >&2
  exit 1
}

STOPPED_WRITERS=()
STOPPED_POSTGRES=false

cleanup() {
  if [[ "${CONSISTENCY_MODE}" == "cold-stop" && ${#COMPOSE_ARGS[@]} -gt 0 ]]; then
    if [[ "${STOPPED_POSTGRES}" == "true" ]]; then
      echo "[C-7 cold-stop] Restarting postgres..."
      if docker compose "${COMPOSE_ARGS[@]}" start postgres; then
        local pg_ready=false
        local attempt
        for ((attempt = 1; attempt <= 30; attempt++)); do
          if docker exec "${POSTGRES_CONTAINER}" pg_isready -U "${PG_USER}" -d "${PG_DB}" >/dev/null 2>&1; then
            pg_ready=true
            break
          fi
          sleep 1
        done
        if [[ "${pg_ready}" != "true" ]]; then
          echo "WARNING: PostgreSQL container '${POSTGRES_CONTAINER}' did not report pg_isready within 30s before starting writer roles." >&2
        fi
      else
        echo "WARNING: Failed to restart postgres cleanly." >&2
      fi
    fi
    if [[ ${#STOPPED_WRITERS[@]} -gt 0 ]]; then
      echo "[C-7 cold-stop] Restarting previously running role services: ${STOPPED_WRITERS[*]}..."
      docker compose "${COMPOSE_ARGS[@]}" start "${STOPPED_WRITERS[@]}" || echo "WARNING: Failed to restart writer role services." >&2
    fi
  fi
}
trap cleanup EXIT

cd "${URL_MONITOR_DIR}"

if [[ "${CONSISTENCY_MODE}" == "snapshot" ]]; then
  echo "WARNING: SNAPSHOT MODE MUST ONLY target a pre-frozen atomic storage-layer snapshot (LVM/ZFS/EBS) — NEVER a live mutating PostgreSQL data volume! Copying a live mutating volume causes physical page corruption." >&2
  if [[ -z "${VOLUME_NAME}" ]]; then
    echo "In snapshot mode, --volume must be specified explicitly pointing to the pre-frozen atomic snapshot volume." >&2
    exit 1
  fi
  RESOLVED_VOLUME="$(resolve_postgres_volume)"
else
  build_compose_args
  RESOLVED_VOLUME="$(resolve_postgres_volume)"

  PS_OUTPUT=""
  if ! PS_OUTPUT="$(docker compose "${COMPOSE_ARGS[@]}" ps --services --status running)"; then
    echo "ERROR: docker compose ps failed; refusing to proceed with cold-stop backup." >&2
    exit 1
  fi

  RUNNING_SERVICES=()
  while IFS= read -r svc; do
    if [[ -n "${svc}" ]]; then
      RUNNING_SERVICES+=("${svc}")
    fi
  done <<< "${PS_OUTPUT}"

  for candidate in api outbox scheduler worker result notification; do
    for running in "${RUNNING_SERVICES[@]:-}"; do
      if [[ "${running}" == "${candidate}" ]]; then
        STOPPED_WRITERS+=("${candidate}")
        break
      fi
    done
  done

  for running in "${RUNNING_SERVICES[@]:-}"; do
    if [[ "${running}" == "postgres" ]]; then
      STOPPED_POSTGRES=true
      break
    fi
  done

  if [[ ${#STOPPED_WRITERS[@]} -gt 0 ]]; then
    echo "[C-7 cold-stop] Stopping writer role services: ${STOPPED_WRITERS[*]}..."
    docker compose "${COMPOSE_ARGS[@]}" stop "${STOPPED_WRITERS[@]}"
  fi
  if [[ "${STOPPED_POSTGRES}" == "true" ]]; then
    echo "[C-7 cold-stop] Stopping postgres cleanly to flush data files..."
    docker compose "${COMPOSE_ARGS[@]}" stop postgres
  fi

  if [[ "$(docker inspect -f '{{.State.Running}}' "${POSTGRES_CONTAINER}" 2>/dev/null || echo 'unknown')" == "true" ]]; then
    echo "ERROR: PostgreSQL container '${POSTGRES_CONTAINER}' is still running; refusing to tar live volume in cold-stop mode." >&2
    exit 1
  fi
fi

TIMESTAMP="$(date -u +%Y%m%dT%H%M%SZ)"
ARCHIVE_NAME="postgres-data-${CONSISTENCY_MODE}-${TIMESTAMP}.tar.gz"
ARCHIVE_PATH="${RESOLVED_OUTPUT_DIR}/${ARCHIVE_NAME}"
SHA_PATH="${ARCHIVE_PATH}.sha256"
MANIFEST_PATH="${ARCHIVE_PATH}.manifest.txt"

echo "[C-7 ${CONSISTENCY_MODE}] Archiving raw volume '${RESOLVED_VOLUME}' -> ${ARCHIVE_PATH} ..."
docker run --rm \
  -v "${RESOLVED_VOLUME}:/source:ro" \
  -v "${RESOLVED_OUTPUT_DIR}:/backup" \
  alpine:3.21 \
  tar -czf "/backup/${ARCHIVE_NAME}" -C /source .

if command -v sha256sum >/dev/null 2>&1; then
  SHA256_HEX="$(sha256sum "${ARCHIVE_PATH}" | awk '{print $1}')"
elif command -v shasum >/dev/null 2>&1; then
  SHA256_HEX="$(shasum -a 256 "${ARCHIVE_PATH}" | awk '{print $1}')"
else
  SHA256_HEX="$(docker run --rm -v "${RESOLVED_OUTPUT_DIR}:/backup:ro" alpine:3.21 sha256sum "/backup/${ARCHIVE_NAME}" | awk '{print $1}')"
fi

printf '%s  %s\n' "${SHA256_HEX}" "${ARCHIVE_NAME}" > "${SHA_PATH}"

cat > "${MANIFEST_PATH}" <<EOF
created_utc=${TIMESTAMP}
policy=C-7-Option-B-raw-volume-only
consistency_mode=${CONSISTENCY_MODE}
volume_name=${RESOLVED_VOLUME}
archive_file=${ARCHIVE_NAME}
sha256=${SHA256_HEX}
retention_policy=7-daily,4-weekly
rpo_target=<=24h
rto_target=<=30m
app_encryption_active_key_version=${ACTIVE_KEY_VERSION}
key_cobackup_required=Co-archive encrypted APP_ENCRYPTION_KEYS + APP_ENCRYPTION_ACTIVE_KEY_VERSION offline alongside this volume archive (D-JSONB). Raw keys are never written here.
EOF

echo "[OK] Volume archive created: ${ARCHIVE_PATH}"
echo "[OK] SHA-256 checksum written: ${SHA_PATH} (${SHA256_HEX})"
echo "[OK] Backup manifest written: ${MANIFEST_PATH}"
echo ""
echo "IMPORTANT (D-JSONB / C-7 Option B):"
echo "  1. Co-backup encrypted APP_ENCRYPTION_KEYS and APP_ENCRYPTION_ACTIVE_KEY_VERSION (active=${ACTIVE_KEY_VERSION}) to off-host encrypted storage alongside this archive."
echo "  2. Restoring postgres_data without the matching key version(s) permanently breaks decryption of stored request_config secrets."
echo "  3. Copy archive, .sha256, and .manifest.txt off-host (daily 02:00 UTC cadence; retain 7 daily / 4 weekly)."
