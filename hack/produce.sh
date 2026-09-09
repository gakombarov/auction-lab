#!/usr/bin/env bash
# Синтетический продюсер для ручной отладки воркера на R=1, c=1 (шаг 4 §5).
# Шлюза (§4.5) ещё нет, а ядро эксперимента отлаживать надо сейчас; это те же
# сорок строк, которые потом послужат для отладки самого шлюза.
#
# Продюсер намеренно ТУПОЙ: равномерные паузы, а не пуассоновский поток.
# Он годится для проверки исполнимости и снятия ВЫВОДов, и НЕ годится для
# измерений — PASTA он нарушает со стороны генератора.
#
#   hack/produce.sh --arm a_ctl_inf --count 200 --m 4 --t1 5 --t2 20
#   hack/produce.sh --arm a_ctl_inf --count 50 --dup      # повторить каждый seq дважды
#   hack/produce.sh --arm a_wrong_id --count 5            # проверить arm_id_mismatch
#
# Переменные: NS (auction-lab), TOPIC (bids), LOTS (2000), RATE_MS (пауза между
# сообщениями, 0 = без пауз).

set -euo pipefail

NS="${NS:-auction-lab}"
TOPIC="${TOPIC:-bids}"
LOTS="${LOTS:-2000}"
RATE_MS="${RATE_MS:-0}"

ARM=""; COUNT=100; M=4; T1=5; T2=20; DUP=0; SEQ_START=1

while [[ $# -gt 0 ]]; do
  case "$1" in
    --arm)   ARM="$2"; shift 2 ;;
    --count) COUNT="$2"; shift 2 ;;
    --m)     M="$2"; shift 2 ;;
    --t1)    T1="$2"; shift 2 ;;
    --t2)    T2="$2"; shift 2 ;;
    --seq)   SEQ_START="$2"; shift 2 ;;
    --dup)   DUP=1; shift ;;
    *) echo "неизвестный аргумент: $1" >&2; exit 1 ;;
  esac
done

if [[ -z "$ARM" ]]; then
  echo "FATAL: --arm обязателен: воркер отбрасывает сообщения с чужим arm_id" >&2
  exit 1
fi

kafka_pod="$(kubectl get pods -n "$NS" -l strimzi.io/kind=Kafka \
             -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)"
if [[ -z "$kafka_pod" ]]; then
  kafka_pod="$(kubectl get pods -n "$NS" -o name | grep -m1 kafka | cut -d/ -f2 || true)"
fi
if [[ -z "$kafka_pod" ]]; then
  echo "FATAL: не найден под Kafka в неймспейсе $NS" >&2
  exit 1
fi

gen() {
  awk -v count="$COUNT" -v m="$M" -v t1="$T1" -v t2="$T2" -v arm="$ARM" \
      -v lots="$LOTS" -v dup="$DUP" -v seq0="$SEQ_START" '
    BEGIN {
      srand(42);   # фиксированный seed: поток воспроизводим между прогонами
      for (i = 0; i < count; i++) {
        seq = seq0 + i;
        delete chosen;
        ids = "";
        picked = 0;
        while (picked < m) {          # выборка БЕЗ возврата: m РАЗЛИЧНЫХ лотов
          id = int(rand() * lots) + 1;
          if (id in chosen) continue;
          chosen[id] = 1;
          ids = (ids == "" ? "" : ids ",") id;
          picked++;
        }
        line = sprintf("{\"lot_ids\":[%s],\"t1_ms\":%s,\"t2_ms\":%s,\"arm_id\":\"%s\",\"seq\":%d,\"bidder_id\":%d,\"amount\":1.00}",
                       ids, t1, t2, arm, seq, int(rand() * 1000) + 1);
        print line;
        if (dup == 1) print line;     # тот же seq второй раз: duplicate_total
      }
    }'
}

echo "продюсер: топик=$TOPIC арм=$ARM сообщений=$COUNT m=$M t1=${T1}ms t2=${T2}ms dup=$DUP"

if [[ "$RATE_MS" == "0" ]]; then
  gen | kubectl exec -i -n "$NS" "$kafka_pod" -- \
    bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic "$TOPIC"
else
  # Паузы нужны, когда надо посмотреть на стенд в динамике, а не залить всё
  # одним пакетом.
  gen | while IFS= read -r line; do
          printf '%s\n' "$line"
          sleep "$(awk -v ms="$RATE_MS" 'BEGIN{print ms/1000}')"
        done | kubectl exec -i -n "$NS" "$kafka_pod" -- \
          bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic "$TOPIC"
fi

echo "готово"
