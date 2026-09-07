#!/usr/bin/env bash
# Сборщик env.json (§6 PROJECT_STATE.md).
# Запускать перед каждой сессией прогонов; runner.py сверяет с последним принятым армом.
#
#   ./scripts/collect-env.sh                 — полный сбор, включая бенчмарки stress-ng (~1-2 мин)
#   ./scripts/collect-env.sh --skip-bench    — без бенчмарков, только топология/версии (быстро)
#   NOMINAL_FREQ_KHZ=<khz> ./scripts/collect-env.sh   — переопределить номинал для другой машины
set -euo pipefail

SELF_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SELF_DIR}/.." && pwd)"
OUT="${REPO_ROOT}/deploy/env.json"
LOCK_FILE="${REPO_ROOT}/deploy/versions.lock"
PROFILE="auction-cluster"
KUBECTL=(minikube -p "${PROFILE}" kubectl --)
STRESS_TIMEOUT="60s"

SKIP_BENCH=0
[ "${1:-}" = "--skip-bench" ] && SKIP_BENCH=1

fail() { echo "ОСТАНОВ: $*" >&2; exit 1; }
for T in jq python3 stress-ng docker; do command -v "$T" >/dev/null || fail "нужен ${T}"; done

if [ -n "${NOMINAL_FREQ_KHZ:-}" ]; then
  NOMINAL_SOURCE="env_override"
else
  NOMINAL_FREQ_KHZ=2900000
  NOMINAL_SOURCE="hardcoded_default_8840hx"
fi

PHYS_CORES=$(lscpu -p=Core,Socket | grep -v '^#' | sort -u -t, -k1,1 -k2,2 | wc -l)
LOG_CORES=$(nproc)
SMT_ENABLED=false
[ "${LOG_CORES}" -gt "${PHYS_CORES}" ] && SMT_ENABLED=true

CPU_LIST_PHYS=$(lscpu -p=CPU,Core,Socket | grep -v '^#' | sort -t, -k2,2n -k3,3n -u -k2,2 | cut -d, -f1 | paste -sd, -)

parse_bogo() {
  python3 -c "
import sys, re
text = sys.stdin.read()
m = re.search(r'cpu\s+\d+\s+[\d\.]+\s+[\d\.]+\s+[\d\.]+\s+([\d\.]+)', text)
if m:
    print(m.group(1))
else:
    sys.exit(1)
"
}

BOGO_HOST_PHYS=0; BOGO_HOST_LOG=0; BOGO_HOST_16=0; BOGO_MINIKUBE_16=0
if [ "${SKIP_BENCH}" -eq 0 ]; then
  echo "==> stress-ng: хост, ${PHYS_CORES} физических ядер (cpus: ${CPU_LIST_PHYS})..."
  BOGO_HOST_PHYS=$(taskset -c "${CPU_LIST_PHYS}" stress-ng --cpu "${PHYS_CORES}" --timeout "${STRESS_TIMEOUT}" --metrics-brief 2>&1 \
    | parse_bogo) || fail "не удалось снять bogo ops (host, ${PHYS_CORES} физ. ядер)"

  echo "==> stress-ng: хост, ${LOG_CORES} логических ядер (SMT on)..."
  BOGO_HOST_LOG=$(stress-ng --cpu "${LOG_CORES}" --timeout "${STRESS_TIMEOUT}" --metrics-brief 2>&1 \
    | parse_bogo) || fail "не удалось снять bogo ops (host, ${LOG_CORES} лог. ядер)"

  echo "==> stress-ng: хост, 16 ядер (базовая линия)..."
  BOGO_HOST_16=$(stress-ng --cpu 16 --timeout "${STRESS_TIMEOUT}" --metrics-brief 2>&1 \
    | parse_bogo) || fail "не удалось снять bogo ops (host, 16 ядер)"

  if minikube status -p "${PROFILE}" --format '{{.Host}}' 2>/dev/null | grep -q Running; then
    echo "==> stress-ng: внутри кластера (16 ядер в Pod debian:bookworm-slim)..."
    "${KUBECTL[@]}" delete pod stress-ng-probe -n default --ignore-not-found --grace-period=0 --force >/dev/null 2>&1 || true

    POD_MANIFEST="$(mktemp)"
    cat > "${POD_MANIFEST}" <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: stress-ng-probe
  namespace: default
spec:
  restartPolicy: Never
  containers:
    - name: stress-ng-probe
      image: debian:bookworm-slim
      command:
        - bash
        - -c
        - |
          set -e
          apt-get update -qq && apt-get install -y -qq stress-ng >/dev/null 2>&1
          stress-ng --version
          stress-ng --cpu 16 --timeout ${STRESS_TIMEOUT} --metrics-brief
EOF
    "${KUBECTL[@]}" apply -f "${POD_MANIFEST}" >/dev/null
    "${KUBECTL[@]}" wait pod/stress-ng-probe -n default --for=jsonpath='{.status.phase}'=Succeeded --timeout=120s \
      || { "${KUBECTL[@]}" logs pod/stress-ng-probe -n default >&2 || true; fail "stress-ng-probe не завершился успешно"; }

    "${KUBECTL[@]}" logs pod/stress-ng-probe -n default > /tmp/stress-ng-minikube.log
    "${KUBECTL[@]}" delete pod stress-ng-probe -n default --ignore-not-found >/dev/null 2>&1
    rm -f "${POD_MANIFEST}"

    echo "    версия stress-ng в поде: $(grep -m1 -oP '(?<=V)[\d.]+' /tmp/stress-ng-minikube.log 2>/dev/null || echo неизвестна)"
    echo "    версия stress-ng на хосте: $(stress-ng --version 2>&1 | grep -oP '(?<=V)[\d.]+' || echo неизвестна)"

    BOGO_MINIKUBE_16=$(parse_bogo < /tmp/stress-ng-minikube.log) \
      || fail "не удалось распарсить bogo ops из Minikube — см. /tmp/stress-ng-minikube.log"
  else
    echo "ПРЕДУПРЕЖДЕНИЕ: кластер ${PROFILE} не запущен, minikube_16_cores_bogo_ops = 0"
  fi
fi

SMT_RATIO=$(python3 -c "print(round(${BOGO_HOST_LOG}/${BOGO_HOST_PHYS}, 4) if ${BOGO_HOST_PHYS} > 0 else 0)")
MK_DELTA_PCT=$(python3 -c "
h, m = ${BOGO_HOST_16}, ${BOGO_MINIKUBE_16}
print(round(abs(h - m) / h * 100, 4) if h > 0 else 0)
")

VERSIONS_JSON="{}"
if [ -f "${LOCK_FILE}" ]; then
  VERSIONS_JSON=$(python3 - <<EOF
import json
d = {}
with open('${LOCK_FILE}') as f:
    for line in f:
        line = line.strip()
        if not line or line.startswith('#') or '=' not in line:
            continue
        k, _, v = line.partition('=')
        d[k.strip()] = v.strip().strip('"').strip("'")
print(json.dumps(d))
EOF
)
fi

GIT_SHA="uncommitted"
if git -C "${REPO_ROOT}" rev-parse HEAD >/dev/null 2>&1; then
  if [ -z "$(git -C "${REPO_ROOT}" status --porcelain)" ]; then
    GIT_SHA="$(git -C "${REPO_ROOT}" rev-parse HEAD)"
  else
    echo "ПРЕДУПРЕЖДЕНИЕ: рабочее дерево не закоммичено — git_sha=uncommitted"
  fi
fi

MINIKUBE_VERSION="$(minikube version --short 2>/dev/null || echo "неизвестна")"

python3 - <<EOF
import json

d = {
  "timestamp": "$(date -u +%Y-%m-%dT%H:%M:%SZ)",
  "git_sha": "${GIT_SHA}",
  "kernel": "$(uname -sr)",
  "minikube_version": "${MINIKUBE_VERSION}",
  "cpu": {
    "physical_cores": ${PHYS_CORES},
    "logical_cores": ${LOG_CORES},
    "smt_enabled": True if "${SMT_ENABLED}".lower() == "true" else False,
    "nominal_freq_khz": ${NOMINAL_FREQ_KHZ},
    "nominal_freq_ghz": round(${NOMINAL_FREQ_KHZ} / 1_000_000, 3),
    "nominal_freq_source": "${NOMINAL_SOURCE}",
    "benchmarks": {
      "stress_duration_s": $(python3 -c "print(int('${STRESS_TIMEOUT}'.rstrip('s')))"),
      "host_${PHYS_CORES}_cores_bogo_ops": ${BOGO_HOST_PHYS},
      "host_${LOG_CORES}_cores_bogo_ops": ${BOGO_HOST_LOG},
      "smt_scaling_ratio": ${SMT_RATIO},
      "host_16_cores_bogo_ops": ${BOGO_HOST_16},
      "minikube_16_cores_bogo_ops": ${BOGO_MINIKUBE_16},
      "minikube_overhead_delta_pct": ${MK_DELTA_PCT}
    }
  },
  "versions_lock": ${VERSIONS_JSON}
}

with open("${OUT}", "w", encoding="utf-8") as f:
    json.dump(d, f, indent=2, ensure_ascii=False)

print(json.dumps(d, indent=2, ensure_ascii=False))
EOF

echo ""
echo "==> ${OUT} записан."
if python3 -c "import sys; sys.exit(0 if float('${MK_DELTA_PCT}') < 10.0 else 1)"; then
  echo "==> Валидация оверхеда Minikube пройдена (< 10%)."
else
  echo "ОСТАНОВ-КАНДИДАТ: расхождение host/minikube ${MK_DELTA_PCT}% ≥ 10% — по 4.1 разбираться до сборки"
fi