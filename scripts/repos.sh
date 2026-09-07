#!/usr/bin/env bash
set -euo pipefail

SELF_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SELF_DIR}/.." && pwd)"

PROFILE="auction-cluster"
NAMESPACE="auction-lab"
LOCK_FILE="${REPO_ROOT}/deploy/versions.lock"
KUBECTL=(minikube -p "${PROFILE}" kubectl --)

if [[ ! -f "${LOCK_FILE}" ]]; then
  echo "ОСТАНОВ: Файл ${LOCK_FILE} не найден" >&2
  exit 1
fi

source "${LOCK_FILE}"

for var in STRIMZI_CHART_VERSION KEDA_CHART_VERSION PROMETHEUS_CHART_VERSION; do
  if [[ -z "${!var:-}" ]]; then
    echo "ОСТАНОВ: Переменная ${var} не определена в ${LOCK_FILE}" >&2
    exit 1
  fi
done

echo "==> Синхронизация контекста kubectl/helm с профилем minikube..."
minikube -p "${PROFILE}" update-context

echo "==> Обновляем репозитории Helm..."
helm repo add strimzi https://strimzi.io/charts --force-update
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts --force-update
helm repo add kedacore https://kedacore.github.io/charts --force-update
helm repo update
echo "==> Репозитории обновлены."

echo "==> Применяем неймспейс, квоту и LimitRange..."
"${KUBECTL[@]}" apply -f "${REPO_ROOT}/deploy/manifests/namespace.yaml"

echo "==> Установка Strimzi Kafka Operator (${STRIMZI_CHART_VERSION})..."
helm upgrade --install strimzi-kafka-operator strimzi/strimzi-kafka-operator \
  --kube-context "${PROFILE}" \
  --namespace "${NAMESPACE}" \
  --version "${STRIMZI_CHART_VERSION}" \
  --set resources.requests.cpu=200m \
  --set resources.requests.memory=384Mi \
  --set resources.limits.cpu=1 \
  --set resources.limits.memory=768Mi \
  --wait --timeout 10m

echo "==> Установка KEDA (${KEDA_CHART_VERSION})..."
helm upgrade --install keda kedacore/keda \
  --kube-context "${PROFILE}" \
  --namespace "${NAMESPACE}" \
  --version "${KEDA_CHART_VERSION}" \
  --set resources.operator.requests.cpu=100m \
  --set resources.operator.requests.memory=128Mi \
  --set resources.operator.limits.cpu=300m \
  --set resources.operator.limits.memory=256Mi \
  --set resources.metricServer.requests.cpu=100m \
  --set resources.metricServer.requests.memory=128Mi \
  --set resources.metricServer.limits.cpu=300m \
  --set resources.metricServer.limits.memory=256Mi \
  --set resources.webhooks.requests.cpu=50m \
  --set resources.webhooks.requests.memory=64Mi \
  --set resources.webhooks.limits.cpu=100m \
  --set resources.webhooks.limits.memory=128Mi \
  --wait --timeout 10m

echo "==> Установка Prometheus Stack (${PROMETHEUS_CHART_VERSION})..."
helm upgrade --install prometheus-stack prometheus-community/kube-prometheus-stack \
  --kube-context "${PROFILE}" \
  --namespace "${NAMESPACE}" \
  --version "${PROMETHEUS_CHART_VERSION}" \
  --set prometheus.prometheusSpec.serviceMonitorSelectorNilUsesHelmValues=false \
  --set prometheus.prometheusSpec.podMonitorSelectorNilUsesHelmValues=false \
  --set prometheus.prometheusSpec.ruleSelectorNilUsesHelmValues=false \
  --set prometheus.prometheusSpec.resources.requests.cpu=300m \
  --set prometheus.prometheusSpec.resources.requests.memory=512Mi \
  --set prometheus.prometheusSpec.resources.limits.cpu=1 \
  --set prometheus.prometheusSpec.resources.limits.memory=1536Mi \
  --set grafana.resources.requests.cpu=100m \
  --set grafana.resources.requests.memory=128Mi \
  --set grafana.resources.limits.cpu=300m \
  --set grafana.resources.limits.memory=384Mi \
  --set alertmanager.alertmanagerSpec.resources.requests.cpu=50m \
  --set alertmanager.alertmanagerSpec.resources.requests.memory=64Mi \
  --set alertmanager.alertmanagerSpec.resources.limits.cpu=100m \
  --set alertmanager.alertmanagerSpec.resources.limits.memory=128Mi \
  --set prometheusOperator.resources.requests.cpu=100m \
  --set prometheusOperator.resources.requests.memory=128Mi \
  --set prometheusOperator.resources.limits.cpu=200m \
  --set prometheusOperator.resources.limits.memory=256Mi \
  --set kubeStateMetrics.enabled=true \
  --set kube-state-metrics.resources.requests.cpu=50m \
  --set kube-state-metrics.resources.requests.memory=64Mi \
  --set kube-state-metrics.resources.limits.cpu=100m \
  --set kube-state-metrics.resources.limits.memory=128Mi \
  --set nodeExporter.enabled=false \
  --set kubeEtcd.enabled=false \
  --set kubeControllerManager.enabled=false \
  --set kubeScheduler.enabled=false \
  --set kubeProxy.enabled=false \
  --wait --timeout 10m

echo "==> Все чарты успешно установлены в профиль ${PROFILE}."