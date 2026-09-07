#!/usr/bin/env bash
set -euo pipefail

PROFILE="auction-cluster"
NAMESPACE="auction-lab"
KUBECTL="minikube -p ${PROFILE} kubectl --"

EXPECTED_JOBS="${EXPECTED_JOBS-gateway worker observer postgres-exporter pgbouncer-exporter kafka}"

fail() { echo "ОСТАНОВ: $*" >&2; exit 1; }
command -v jq >/dev/null || fail "нужен jq"
command -v curl >/dev/null || fail "нужен curl"

echo "==> Ожидание готовности подов в ${NAMESPACE}..."
${KUBECTL} wait --for=condition=Ready pods --all -n "${NAMESPACE}" \
  --field-selector=status.phase!=Succeeded --timeout=300s || {
    echo "--- поды не в Running:" >&2
    ${KUBECTL} get pods -n "${NAMESPACE}" --field-selector=status.phase!=Running >&2
    fail "не все поды Ready в ${NAMESPACE}"
  }

echo "==> Проверка QoS (И-12: нигде request == limit)..."
GUAR=$(${KUBECTL} get pods -n "${NAMESPACE}" -o json \
  | jq -r '[.items[] | select(.status.qosClass=="Guaranteed") | .metadata.name] | join(" ")')
[ -z "${GUAR}" ] || fail "И-12: поды с Guaranteed QoS: ${GUAR}"

echo "==> Квота:"
${KUBECTL} describe quota lab-quota -n "${NAMESPACE}" | tail -n 6

if [ -z "${EXPECTED_JOBS}" ]; then
  echo "OK: поды Ready, QoS Burstable везде. Проверка таргетов пропущена."
  exit 0
fi

echo "==> Поиск пода Prometheus..."
PROM_POD=$(${KUBECTL} get pod -n "${NAMESPACE}" -l app.kubernetes.io/name=prometheus \
  -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)
[ -n "${PROM_POD}" ] || fail "под Prometheus не найден в ${NAMESPACE}"

echo "==> Port-forward к Prometheus..."
${KUBECTL} port-forward -n "${NAMESPACE}" "pod/${PROM_POD}" 19090:9090 >/tmp/verify-pf.log 2>&1 &
PF_PID=$!
trap '[ -n "${PF_PID:-}" ] && kill "${PF_PID}" 2>/dev/null || true' EXIT

for i in $(seq 1 20); do
  curl -sf --max-time 1 http://localhost:19090/-/ready >/dev/null 2>&1 && break
  sleep 0.5
  [ "${i}" -eq 20 ] && fail "port-forward не поднялся за 10с, см. /tmp/verify-pf.log"
done

TARGETS_JSON=$(curl -sf --max-time 5 http://localhost:19090/api/v1/targets) \
  || fail "не удалось снять /api/v1/targets"

echo "==> Таргеты Prometheus:"
for J in ${EXPECTED_JOBS}; do
  UP=$(echo "${TARGETS_JSON}" | jq -r --arg j "$J" \
    '[.data.activeTargets[] | select(.labels.job==$j and .health=="up")] | length')
  [ "${UP}" -ge 1 ] || fail "job=${J}: 0 up-таргетов — ServiceMonitor не подхвачен Prometheus"
  echo "    job=${J}: ${UP} up"
done

echo "OK: поды Ready, QoS Burstable везде, все ожидаемые job'ы скрейпятся."