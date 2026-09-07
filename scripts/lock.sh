#!/usr/bin/env bash
# Резолвер versions.lock.
#
#   ./scripts/lock.sh          — собрать версии чартов и digest'ы образов
#   ./scripts/lock.sh --kafka  — дозаполнить только KAFKA_* из установленного оператора Strimzi
#
# На каждый образ три поля:
#   *_IMAGE_TAG     — тег, по которому тянули. Справочный
#   *_VERSION       — версия компонента, в таблицу версий статьи (§4.12)
#   *_IMAGE_DIGEST  — в манифесты идёт ТОЛЬКО это (И-17)
#
# Прежний versions.lock сохраняется в versions.lock.bak.
set -euo pipefail

SELF_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SELF_DIR}/.." && pwd)"
OUT="${REPO_ROOT}/deploy/versions.lock"
PROFILE="auction-cluster"
NAMESPACE="auction-lab"
KUBECTL="minikube -p ${PROFILE} kubectl --"

fail() { echo "ОСТАНОВ: $*" >&2; exit 1; }
for T in jq helm docker; do command -v "$T" >/dev/null || fail "нужен ${T}"; done

MODE="all"
[ "${1:-}" = "--kafka" ] && MODE="kafka"

IMAGES=(
  "POSTGRES|postgres:16"
  "PGBOUNCER|edoburu/pgbouncer:v1.25.2-p0"
  "POSTGRES_EXPORTER|quay.io/prometheuscommunity/postgres-exporter:latest"
  "PGBOUNCER_EXPORTER|quay.io/prometheuscommunity/pgbouncer-exporter:latest"
)
CHARTS=(
  "STRIMZI|strimzi/strimzi-kafka-operator"
  "KEDA|kedacore/keda"
  "PROMETHEUS|prometheus-community/kube-prometheus-stack"
)

image_version() {
  local json v
  json="$(docker inspect "$1")"
  v="$(jq -r '.[0].Config.Labels["org.opencontainers.image.version"] // empty' <<<"${json}")"
  [ -n "${v}" ] && { echo "${v}"; return; }
  v="$(jq -r '.[0].Config.Labels["version"] // empty' <<<"${json}")"
  [ -n "${v}" ] && { echo "${v}"; return; }
  v="$(jq -r '.[0].Config.Env[]? // empty' <<<"${json}" \
      | grep -E '_VERSION=' | grep -vE '^(GOSU|TINI|LANG|GPG)' | head -1 | cut -d= -f2- || true)"
  [ -n "${v}" ] && { echo "${v%%-*}"; return; }
  echo "неизвестна"
}

resolve_kafka() {
  K_VER=""; K_TAG=""; K_DIG=""
  local raw md
  raw="$(${KUBECTL} -n "${NAMESPACE}" get deploy strimzi-cluster-operator \
    -o jsonpath='{.spec.template.spec.containers[0].env[?(@.name=="STRIMZI_KAFKA_IMAGES")].value}' \
    2>/dev/null || true)"
  [ -n "${raw}" ] || return 0
  K_VER="$(tr ' ' '\n' <<<"${raw}" | grep -E '^[0-9]+\.[0-9]+' | cut -d= -f1 | sort -V | tail -1)"
  K_TAG="$(tr ' ' '\n' <<<"${raw}" | grep -- "^${K_VER}=" | cut -d= -f2- | head -1)"
  [ -n "${K_TAG}" ] || return 0
  md="$(docker manifest inspect "${K_TAG}" 2>/dev/null | jq -r '.manifests[0].digest // empty' || true)"
  if [ -n "${md}" ]; then
    K_DIG="${K_TAG%%:*}@${md}"
  else
    echo "    тянем ${K_TAG} (manifest inspect недоступен)..."
    docker pull "${K_TAG}" && K_DIG="$(docker inspect "${K_TAG}" --format '{{index .RepoDigests 0}}')"
  fi
}

TMP="$(mktemp)"

if [ "${MODE}" = "kafka" ]; then
  [ -s "${OUT}" ] || fail "${OUT} пуст — сначала запусти ./scripts/lock.sh без флагов"
  echo "==> Kafka из оператора Strimzi..."
  resolve_kafka
  [ -n "${K_VER}" ] || fail "strimzi-cluster-operator не найден в ${NAMESPACE} — сначала repos.sh"
  [ -n "${K_DIG}" ] || fail "не удалось снять digest для ${K_TAG}"
  echo "    kafka ${K_VER}  ${K_DIG##*@}"
  grep -v '^KAFKA_' "${OUT}" > "${TMP}"
  { echo "KAFKA_VERSION=\"${K_VER}\""
    echo "KAFKA_IMAGE_TAG=\"${K_TAG}\""
    echo "KAFKA_IMAGE_DIGEST=\"${K_DIG}\""; } >> "${TMP}"
  cp "${OUT}" "${OUT}.bak"
  mv "${TMP}" "${OUT}"
  echo "==> ${OUT} обновлён (прежний — ${OUT}.bak)"
  exit 0
fi

echo "==> Индексы Helm..."
helm repo add strimzi https://strimzi.io/charts --force-update >/dev/null
helm repo add kedacore https://kedacore.github.io/charts --force-update >/dev/null
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts --force-update >/dev/null
helm repo update >/dev/null

{
  echo "# versions.lock — lock.sh, $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "# В манифесты идёт ТОЛЬКО *_IMAGE_DIGEST (И-17)."
  echo "# *_VERSION — для таблицы версий статьи. *_IMAGE_TAG — справочный."
  echo "# Совместимость чартов с версией кластера проверяется вручную."
  echo ""
} > "${TMP}"

echo "==> Чарты:"
for E in "${CHARTS[@]}"; do
  V="${E%%|*}"; CHART="${E##*|}"
  read -r CV AV <<< "$(helm search repo "${CHART}" -o json \
    | jq -r --arg c "${CHART}" '[.[] | select(.name==$c)][0] | "\(.version) \(.app_version)"')"
  [ -n "${CV}" ] && [ "${CV}" != "null" ] || fail "чарт ${CHART} не найден в индексе"
  printf '    %-46s chart=%-10s app=%s\n' "${CHART}" "${CV}" "${AV}"
  { echo "${V}_CHART_NAME=\"${CHART}\""
    echo "${V}_CHART_VERSION=\"${CV}\""
    echo "${V}_APP_VERSION=\"${AV}\""
    echo ""; } >> "${TMP}"
done

echo "==> Образы (прогресс докачки виден построчно):"
for E in "${IMAGES[@]}"; do
  V="${E%%|*}"; REF="${E##*|}"
  echo "--- ${REF}"
  docker pull "${REF}" || fail "не удалось скачать ${REF}"
  DIG="$(docker inspect "${REF}" --format '{{index .RepoDigests 0}}' 2>/dev/null)" \
    || fail "у ${REF} нет RepoDigests"
  VER="$(image_version "${REF}")"
  printf '    версия %-14s digest %s\n' "${VER}" "${DIG##*@}"
  { echo "${V}_IMAGE_TAG=\"${REF}\""
    echo "${V}_VERSION=\"${VER}\""
    echo "${V}_IMAGE_DIGEST=\"${DIG}\""
    echo ""; } >> "${TMP}"
done

echo "==> Kafka:"
resolve_kafka
if [ -n "${K_VER}" ]; then
  echo "    kafka ${K_VER}  ${K_DIG##*@}"
else
  echo "    оператор Strimzi не найден — после repos.sh запусти ./scripts/lock.sh --kafka"
fi
{ echo "# spec.kafka.version в Kafka CR (4.4), берётся у оператора Strimzi"
  echo "KAFKA_VERSION=\"${K_VER}\""
  echo "KAFKA_IMAGE_TAG=\"${K_TAG}\""
  echo "KAFKA_IMAGE_DIGEST=\"${K_DIG}\""; } >> "${TMP}"

[ -s "${OUT}" ] && cp "${OUT}" "${OUT}.bak"
mv "${TMP}" "${OUT}"
echo ""
echo "==> ${OUT} записан."
[ -z "${K_VER}" ] && echo "==> KAFKA_* пусты. После repos.sh: ./scripts/lock.sh --kafka"
exit 0