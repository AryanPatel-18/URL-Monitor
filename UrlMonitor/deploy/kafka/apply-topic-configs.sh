#!/usr/bin/env bash
set -euo pipefail

# ==============================================================================
# Idempotent Kafka Topic Config & C-2 Scale-Up Script (Phase 8: K-9, K-2, C-2)
# ==============================================================================
# Applies K-9 tiered retention.ms, cleanup.policy=delete, and K-2
# min.insync.replicas across all 9 Monitor URLs Kafka topics on existing
# persistent broker volumes (Spring KafkaAdmin only creates missing topics).
# ==============================================================================

KAFKA_BIN="${KAFKA_BIN:-/opt/kafka/bin}"
BOOTSTRAP_SERVER="${KAFKA_BOOTSTRAP_SERVERS:-kafka:29092}"
MODE="dev"
DRY_RUN=false
SCALE_12=false

usage() {
  cat <<'EOF'
Usage: apply-topic-configs.sh [OPTIONS]

Options:
  --bootstrap-server <addr>  Kafka bootstrap server (default: kafka:29092)
  --mode <dev|ha>            dev sets min.insync.replicas=1; ha sets min.insync.replicas=2 (default: dev)
  --dry-run                  Print kafka-configs.sh / kafka-topics.sh commands without executing
  --scale-12                 Scale checks.due and checks.results to 12 partitions (C-2 >=10k tier)
  -h, --help                 Show this help message
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --bootstrap-server)
      if [[ $# -lt 2 ]]; then
        echo "ERROR: --bootstrap-server requires an argument" >&2
        exit 1
      fi
      BOOTSTRAP_SERVER="$2"
      shift 2
      ;;
    --mode)
      if [[ $# -lt 2 ]]; then
        echo "ERROR: --mode requires an argument (dev|ha)" >&2
        exit 1
      fi
      MODE="$2"
      shift 2
      ;;
    --dry-run)
      DRY_RUN=true
      shift
      ;;
    --scale-12)
      SCALE_12=true
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "ERROR: Unknown option: $1" >&2
      usage >&2
      exit 1
      ;;
  esac
done

case "$MODE" in
  dev)
    MIN_ISR="${KAFKA_MIN_INSYNC_REPLICAS_DEV:-1}"
    ;;
  ha)
    MIN_ISR="${KAFKA_MIN_INSYNC_REPLICAS_HA:-2}"
    ;;
  *)
    echo "ERROR: Invalid --mode '$MODE'. Expected 'dev' or 'ha'." >&2
    exit 1
    ;;
esac

# K-9 retention tiers (24h = 86400000ms, 7d = 604800000ms, 30d = 2592000000ms)
RET_CONFIG_EVENTS="${KAFKA_RETENTION_MS_CONFIG_EVENTS:-604800000}"
RET_CHECKS_DUE="${KAFKA_RETENTION_MS_CHECKS_DUE:-86400000}"
RET_CHECKS_DUE_RETRY="${KAFKA_RETENTION_MS_CHECKS_DUE_RETRY:-86400000}"
RET_CHECKS_DUE_DLQ="${KAFKA_RETENTION_MS_CHECKS_DUE_DLQ:-2592000000}"
RET_CHECKS_RESULTS="${KAFKA_RETENTION_MS_CHECKS_RESULTS:-86400000}"
RET_CHECKS_RESULTS_DLQ="${KAFKA_RETENTION_MS_CHECKS_RESULTS_DLQ:-2592000000}"
RET_NOTIFICATIONS="${KAFKA_RETENTION_MS_NOTIFICATIONS:-604800000}"
RET_NOTIFICATIONS_RETRY="${KAFKA_RETENTION_MS_NOTIFICATIONS_RETRY:-604800000}"
RET_NOTIFICATIONS_DLQ="${KAFKA_RETENTION_MS_NOTIFICATIONS_DLQ:-2592000000}"

run_cmd() {
  if [[ "$DRY_RUN" == "true" ]]; then
    printf '[DRY-RUN] %s\n' "$*"
  else
    "$@"
  fi
}

alter_topic_config() {
  local topic="$1"
  local retention_ms="$2"
  local config_str="cleanup.policy=delete,retention.ms=${retention_ms},min.insync.replicas=${MIN_ISR}"

  if [[ -n "${KAFKA_RETENTION_BYTES:-}" ]]; then
    config_str="${config_str},retention.bytes=${KAFKA_RETENTION_BYTES}"
  fi

  if [[ "${DRY_RUN}" != "true" ]]; then
    local describe_out rf
    describe_out="$("${KAFKA_BIN}/kafka-topics.sh" --bootstrap-server "${BOOTSTRAP_SERVER}" --describe --topic "${topic}")"
    rf="$(printf '%s\n' "${describe_out}" | awk -F'ReplicationFactor:[[:space:]]*' 'NR==1{split($2,a,/[[:space:]]+/); print a[1]}')"
    if [[ -z "${rf}" || ! "${rf}" =~ ^[0-9]+$ ]]; then
      echo "ERROR: Could not determine ReplicationFactor for topic '${topic}'." >&2
      exit 1
    fi
    if [[ "${rf}" -lt "${MIN_ISR}" ]]; then
      echo "ERROR: Topic '${topic}' has ReplicationFactor=${rf} < min.insync.replicas=${MIN_ISR}; reassign replicas to >= ${MIN_ISR} before applying --mode ${MODE}." >&2
      exit 1
    fi
  fi

  echo "Applying topic config to '${topic}' (mode=${MODE}, retention.ms=${retention_ms}, min.insync.replicas=${MIN_ISR})..."
  run_cmd "${KAFKA_BIN}/kafka-configs.sh" \
    --bootstrap-server "${BOOTSTRAP_SERVER}" \
    --entity-type topics \
    --entity-name "${topic}" \
    --alter \
    --add-config "${config_str}"
}

TOPICS=(
  "monitor.config-events:${RET_CONFIG_EVENTS}"
  "checks.due:${RET_CHECKS_DUE}"
  "checks.due.retry:${RET_CHECKS_DUE_RETRY}"
  "checks.due.dlq:${RET_CHECKS_DUE_DLQ}"
  "checks.results:${RET_CHECKS_RESULTS}"
  "checks.results.dlq:${RET_CHECKS_RESULTS_DLQ}"
  "notifications:${RET_NOTIFICATIONS}"
  "notifications.retry:${RET_NOTIFICATIONS_RETRY}"
  "notifications.dlq:${RET_NOTIFICATIONS_DLQ}"
)

for entry in "${TOPICS[@]}"; do
  topic="${entry%%:*}"
  retention_ms="${entry##*:}"
  alter_topic_config "${topic}" "${retention_ms}"
done

if [[ "$SCALE_12" == "true" ]]; then
  cat >&2 <<'EOF'
================================================================================
WARNING (K-7 / C-2 Partition Scale-Up to 12 Partitions):
  Increasing partitions on 'checks.due' and 'checks.results' alters Kafka's
  murmur2(monitor_request_id) % partitions hash assignment for in-flight keys!
  1. Quiesce/drain active producers & in-flight checks before scaling partitions
     if strict per-request ordering across the transition window is required.
  2. Retry topics ('checks.due.retry' and 'notifications.retry') intentionally
     remain at 3 partitions unless WorkerKafkaConfig / NotificationKafkaConfig
     consumer concurrency is also updated to match.
================================================================================
EOF

  for scale_topic in "checks.due" "checks.results"; do
    if [[ "${DRY_RUN}" != "true" ]]; then
      describe_scale="$("${KAFKA_BIN}/kafka-topics.sh" --bootstrap-server "${BOOTSTRAP_SERVER}" --describe --topic "${scale_topic}")"
      current_parts="$(printf '%s\n' "${describe_scale}" | awk -F'PartitionCount:[[:space:]]*' 'NR==1{split($2,a,/[[:space:]]+/); print a[1]}')"
      if [[ -z "${current_parts}" || ! "${current_parts}" =~ ^[0-9]+$ ]]; then
        echo "ERROR: Could not determine PartitionCount for topic '${scale_topic}'." >&2
        exit 1
      fi
      if [[ "${current_parts}" -ge 12 ]]; then
        echo "Topic '${scale_topic}' already has ${current_parts} partitions (>= 12); skipping."
        continue
      fi
    fi
    echo "Scaling '${scale_topic}' to 12 partitions (C-2 >= 10,000 requests tier)..."
    run_cmd "${KAFKA_BIN}/kafka-topics.sh" \
      --bootstrap-server "${BOOTSTRAP_SERVER}" \
      --alter \
      --topic "${scale_topic}" \
      --partitions 12
  done
fi

echo "Done applying Kafka topic configurations (mode=${MODE}, bootstrap=${BOOTSTRAP_SERVER})."
