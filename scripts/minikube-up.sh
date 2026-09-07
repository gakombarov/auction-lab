#!/usr/bin/env bash
set -euo pipefail

fail() {
  echo "ОСТАНОВ: $*" >&2
  exit 1
}

SELF_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SELF_DIR}/.." && pwd)"

PROFILE="auction-cluster"
CPUS=16
MEM_MIB=26624
K8S_VERSION="v1.35.4"

KUBECTL="minikube -p ${PROFILE} kubectl --"

STATUS=$(minikube status -p "${PROFILE}" --format '{{.Host}}' 2>/dev/null || echo "Nonexistent")

if [ "${STATUS}" = "Running" ]; then
  echo "==> Кластер ${PROFILE} уже запущен, переиспользуем..."
elif [ "${STATUS}" = "Stopped" ]; then
  echo "==> Кластер ${PROFILE} остановлен, запускаем..."
  minikube start --profile="${PROFILE}"
else
  echo "==> Создаем кластер ${PROFILE} (${CPUS} CPU, ${MEM_MIB} MiB)..."
  minikube start \
      --profile="${PROFILE}" \
      --cpus="${CPUS}" \
      --memory="${MEM_MIB}" \
      --kubernetes-version="${K8S_VERSION}" \
      --driver=docker
fi

${KUBECTL} version --client >/dev/null 2>&1 || true

read_cpu_limits() {
  NANO=$(docker inspect "${PROFILE}" --format '{{.HostConfig.NanoCpus}}' 2>/dev/null || echo 0)
  QUOTA=$(docker inspect "${PROFILE}" --format '{{.HostConfig.CpuQuota}}' 2>/dev/null || echo 0)
  PERIOD=$(docker inspect "${PROFILE}" --format '{{.HostConfig.CpuPeriod}}' 2>/dev/null || echo 0)
}

MEMB=$(docker inspect "${PROFILE}" --format '{{.HostConfig.Memory}}' 2>/dev/null || echo 0)

read_cpu_limits
if [ "${NANO}" = "0" ] && [ "${QUOTA}" = "0" ]; then
  echo "==> minikube не проставил CPU-квоту, пробуем docker update..."
  docker update --cpus="${CPUS}" "${PROFILE}" >/dev/null 2>&1 || true
  read_cpu_limits
fi

if [ "${NANO}" != "0" ]; then
  EXPECTED_NANO=$((CPUS * 1000000000))
  [ "${NANO}" = "${EXPECTED_NANO}" ] \
    || fail "docker NanoCpus=${NANO}, ожидалось ${EXPECTED_NANO} (${CPUS} CPU)"
  echo "==> CPU-квота подтверждена (NanoCpus): ${CPUS}"
elif [ "${QUOTA}" -gt 0 ] && [ "${PERIOD}" -gt 0 ]; then
  GOT_CPUS=$((QUOTA / PERIOD))
  [ "${GOT_CPUS}" = "${CPUS}" ] \
    || fail "docker CpuQuota/CpuPeriod=${QUOTA}/${PERIOD}=${GOT_CPUS}, ожидалось ${CPUS}"
  echo "==> CPU-квота подтверждена (CpuQuota/CpuPeriod): ${GOT_CPUS}"
else
  fail "CPU-квота контейнера отсутствует. Диагностика: docker info 2>&1 | grep -i cgroup ; cat /sys/fs/cgroup/cgroup.controllers"
fi

EXPECTED_MEM_BYTES=$((MEM_MIB * 1024 * 1024))
DIFF_MEM=$(( MEMB > EXPECTED_MEM_BYTES ? MEMB - EXPECTED_MEM_BYTES : EXPECTED_MEM_BYTES - MEMB ))
[ "${DIFF_MEM}" -le $((4 * 1024 * 1024)) ] \
  || fail "docker Memory=${MEMB}, ожидалось ~${EXPECTED_MEM_BYTES} байт"
echo "==> Память контейнера подтверждена: $((MEMB / 1024 / 1024)) MiB"

echo "==> Ожидание готовности узла..."
${KUBECTL} wait --for=condition=Ready nodes --all --timeout=120s

NODE_CPU=$(${KUBECTL} get node -o jsonpath='{.items[0].status.capacity.cpu}')
RAW_MEM=$(${KUBECTL} get node -o jsonpath='{.items[0].status.capacity.memory}')
SRV=$(${KUBECTL} get node -o jsonpath='{.items[0].status.nodeInfo.kubeletVersion}')
[ "${SRV}" = "${K8S_VERSION}" ] || fail "kubelet ${SRV} != запрошенной ${K8S_VERSION}"

if [[ "${RAW_MEM}" =~ ^([0-9]+)Ki$ ]]; then
  NODE_MEM_MIB=$(( BASH_REMATCH[1] / 1024 ))
elif [[ "${RAW_MEM}" =~ ^([0-9]+)Mi$ ]]; then
  NODE_MEM_MIB="${BASH_REMATCH[1]}"
elif [[ "${RAW_MEM}" =~ ^([0-9]+)Gi$ ]]; then
  NODE_MEM_MIB=$(( BASH_REMATCH[1] * 1024 ))
elif [[ "${RAW_MEM}" =~ ^([0-9]+)$ ]]; then
  NODE_MEM_MIB=$(( BASH_REMATCH[1] / 1024 / 1024 ))
else
  NODE_MEM_MIB="unknown"
fi

mkdir -p "${REPO_ROOT}/deploy"
{
  echo "minikube=$(minikube version --short)"
  echo "kubernetes=${SRV}"
  echo "kicbase_image=$(docker inspect "${PROFILE}" --format '{{.Config.Image}}')"
  echo "kicbase_id=$(docker inspect "${PROFILE}" --format '{{.Image}}')"
  echo "docker_nanocpus=${NANO}"
  echo "docker_cpu_quota=${QUOTA}"
  echo "docker_cpu_period=${PERIOD}"
  echo "docker_memory_bytes=${MEMB}"
} > "${REPO_ROOT}/deploy/cluster.lock"

echo "==> deploy/cluster.lock записан"
echo "==> Кластер готов: ${NODE_CPU} CPU capacity, ~${NODE_MEM_MIB} MiB, K8s ${SRV}"