#!/usr/bin/env bash
# Сверка ЭФФЕКТИВНОЙ конфигурации воркера с запиненной в репозитории.
#
# Чек-лист перечисляет решения, которые принял автор. Параметры, которых автор
# не касался, берутся из дефолтов библиотеки и меняются между версиями молча —
# поймать это может только дамп фактических значений, сверяемый ассертом.
#
#   hack/check-worker-config.sh                       # сверить с запиненным
#   hack/check-worker-config.sh --pin                 # записать запиненный файл
#
# Переменные: NS (по умолчанию auction-lab), EXPECTED (путь к запиненному файлу).

set -euo pipefail

NS="${NS:-auction-lab}"
EXPECTED="${EXPECTED:-deploy/manifests/worker/worker-config-expected.txt}"
MODE="${1:-check}"

# Ключи, отсутствие которых означает обрезанный лог, а не совпадение.
REQUIRED_KEYS=(
  GIT_SHA GO_VERSION GOMAXPROCS GOGC GOMEMLIMIT
  ARM_ID ARM_M ARM_KEFF ARM_THETA ARM_R_MAX ARM_COMMIT_MODE ARM_KEY_MODE ARM_C
  DATABASE_DSN
  PG_POOL_MIN_CONNS PG_POOL_MAX_CONNS PG_POOL_MAX_CONN_LIFETIME_SEC
  PG_POOL_MAX_CONN_IDLE_TIME_SEC PG_POOL_HEALTH_CHECK_PERIOD_SEC
  PG_POOL_MAX_CONN_LIFETIME_JITTER_SEC POOL_WARMUP_TIMEOUT_MS
  KAFKA_BOOTSTRAP_SERVERS KAFKA_TOPIC KAFKA_CONSUMER_GROUP KAFKA_COMMIT_INTERVAL_MS
  KAFKA_CHANNEL_BUFFER_SIZE KAFKA_MAX_PROCESSING_TIME_MS KAFKA_SESSION_TIMEOUT_MS
  KAFKA_HEARTBEAT_INTERVAL_MS KAFKA_REBALANCE_TIMEOUT_MS KAFKA_MAX_WAIT_TIME_MS
  KAFKA_FETCH_MIN_BYTES KAFKA_FETCH_DEFAULT_BYTES KAFKA_FETCH_MAX_BYTES
  WORKER_CONCURRENCY WORKER_QUEUE_CAP WORKER_DEDUP_CAP WORKER_METRICS_ADDR
  SHUTDOWN_DRAIN_TIMEOUT_MS
  SARAMA_VERSION SARAMA_GROUP_STRATEGIES SARAMA_INITIAL_OFFSET
  SARAMA_AUTOCOMMIT_ENABLE SARAMA_AUTOCOMMIT_INTERVAL SARAMA_MAX_PROCESSING_TIME
  SARAMA_SESSION_TIMEOUT SARAMA_HEARTBEAT_INTERVAL SARAMA_REBALANCE_TIMEOUT
  SARAMA_CHANNEL_BUFFER_SIZE SARAMA_FETCH_MIN SARAMA_FETCH_DEFAULT SARAMA_FETCH_MAX
  PGX_MAX_CONNS PGX_MIN_CONNS PGX_MAX_CONN_LIFETIME PGX_MAX_CONN_IDLE_TIME
  PGX_HEALTH_CHECK_PERIOD PGX_EXEC_MODE
)

pod="$(kubectl get pods -n "$NS" -l app.kubernetes.io/name=worker \
        -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)"
if [[ -z "$pod" ]]; then
  echo "FATAL: в неймспейсе $NS нет подов воркера (replicas: 0?)" >&2
  exit 1
fi

# Из строки лога `<timestamp> [INIT] cfg KEY=value (source)` остаётся
# `KEY=value (source)`. Timestamp режется, чтобы дамп был сравним между
# прогонами.
actual="$(kubectl logs -n "$NS" "$pod" \
  | sed -n 's/.*\[INIT\] cfg \(.*\)$/\1/p' \
  | LC_ALL=C sort -u)"

missing=()
for key in "${REQUIRED_KEYS[@]}"; do
  grep -q "^${key}=" <<<"$actual" || missing+=("$key")
done
if (( ${#missing[@]} > 0 )); then
  echo "FATAL: в дампе пода нет ключей: ${missing[*]}" >&2
  echo "       (лог обрезан ротацией или воркер не дошёл до инициализации Kafka)" >&2
  exit 1
fi

if [[ "$MODE" == "--pin" ]]; then
  mkdir -p "$(dirname "$EXPECTED")"
  printf '%s\n' "$actual" > "$EXPECTED"
  echo "OK: запинено $(wc -l < "$EXPECTED") строк в $EXPECTED (под $pod)"
  echo "    ВНИМАНИЕ: ARM_ID и производные меняются от арма к арму —"
  echo "    пинить на контрольном арме и сверять с --ignore-arm."
  exit 0
fi

if [[ ! -f "$EXPECTED" ]]; then
  echo "FATAL: нет запиненного файла $EXPECTED — сначала hack/check-worker-config.sh --pin" >&2
  exit 1
fi

if diff -u "$EXPECTED" <(printf '%s\n' "$actual"); then
  echo "OK: эффективная конфигурация воркера совпадает с запиненной ($pod)"
else
  echo >&2
  echo "FATAL: конфигурация пода разошлась с запиненной." >&2
  echo "       Строки со знаком '-' есть в репозитории и нет в процессе;" >&2
  echo "       со знаком '+' — наоборот. Источник (env/default/derived)" >&2
  echo "       показывает, кто именно поменялся: ConfigMap или дефолт библиотеки." >&2
  exit 1
fi
