#!/usr/bin/env bash
set -euo pipefail

NAMESPACE="${NAMESPACE:-auction-lab}"
KAFKA_POD="${KAFKA_POD:-auction-cluster-dual-role-0}"
CONSUMER_GROUP="${CONSUMER_GROUP:-bid-workers}"
TOPIC="${TOPIC:-bids}"
WORKER_DEPLOY="${WORKER_DEPLOY:-worker}"

echo "==> [kafka-reset-offsets] Подготовка топика '${TOPIC}' и группы '${CONSUMER_GROUP}' (ns: ${NAMESPACE})..."

# Воркер — StatefulSet с updateStrategy OnDelete (§4.6-A): rollout status для
# него не работает, ждём исчезновения подов напрямую.
if kubectl get statefulset "${WORKER_DEPLOY}" -n "${NAMESPACE}" >/dev/null 2>&1; then
    CURRENT_REPLICAS=$(kubectl get statefulset "${WORKER_DEPLOY}" -n "${NAMESPACE}" -o jsonpath='{.spec.replicas}')
    if [ "${CURRENT_REPLICAS}" -ne 0 ]; then
        echo "--> Масштабирование ${WORKER_DEPLOY} в 0 реплик..."
        kubectl scale statefulset "${WORKER_DEPLOY}" -n "${NAMESPACE}" --replicas=0
        kubectl wait --for=delete pod -l app.kubernetes.io/name=worker -n "${NAMESPACE}" --timeout=60s
    fi
fi

echo "--> Проверка регистрации группы '${CONSUMER_GROUP}'..."
GROUP_EXISTS=$(kubectl exec -n "${NAMESPACE}" "${KAFKA_POD}" -c kafka -- \
    bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list 2>/dev/null \
    | grep -Fx "${CONSUMER_GROUP}" || true)

if [ -z "${GROUP_EXISTS}" ]; then
    echo "--> [INFO] Группа '${CONSUMER_GROUP}' не зарегистрирована на брокере (первый запуск). Сброс офсетов пропущен."
    exit 0
fi

echo "--> Ожидание освобождения группы ${CONSUMER_GROUP} (состояние Empty/Dead)..."
MAX_ATTEMPTS=30
ATTEMPT=0
while [ $ATTEMPT -lt $MAX_ATTEMPTS ]; do
    STATE=$(kubectl exec -n "${NAMESPACE}" "${KAFKA_POD}" -c kafka -- \
        bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group "${CONSUMER_GROUP}" --state 2>/dev/null \
        | awk 'NR>1 {print $2}' || true)

    if [ "${STATE}" = "Empty" ] || [ "${STATE}" = "Dead" ]; then
        echo "--> Группа ${CONSUMER_GROUP} освобождена (состояние: ${STATE})."
        break
    fi

    echo "    Текущее состояние: '${STATE:-Unknown}', ожидание (попытка $((ATTEMPT+1))/${MAX_ATTEMPTS})..."
    sleep 1
    ATTEMPT=$((ATTEMPT + 1))
done

if [ $ATTEMPT -eq $MAX_ATTEMPTS ]; then
    echo "ОСТАНОВ: Группа ${CONSUMER_GROUP} не перешла в состояние Empty/Dead за ${MAX_ATTEMPTS}c (текущее: ${STATE})" >&2
    exit 1
fi

echo "--> Сброс офсетов группы ${CONSUMER_GROUP} к latest..."
kubectl exec -n "${NAMESPACE}" "${KAFKA_POD}" -c kafka -- \
    bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
    --group "${CONSUMER_GROUP}" \
    --reset-offsets --to-latest \
    --topic "${TOPIC}" \
    --execute > /dev/null

echo "--> Валидация нулевого лага..."
TOTAL_LAG=$(kubectl exec -n "${NAMESPACE}" "${KAFKA_POD}" -c kafka -- \
    bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group "${CONSUMER_GROUP}" --describe 2>/dev/null \
    | awk 'NR>1 && $6 ~ /^[0-9]+$/ {sum += $6} END {print sum+0}')

if [ "${TOTAL_LAG}" -ne 0 ]; then
    echo "ОСТАНОВ: Сброс не удался, суммарный лаг группы = ${TOTAL_LAG} (ожидался 0)!" >&2
    exit 1
fi

echo "==> [kafka-reset-offsets] Успешно: офсеты сброшены к latest, суммарный лаг = 0."