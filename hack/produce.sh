#!/usr/bin/env bash
# Синтетический продюсер для ручной отладки воркера на R=1, c=1 (шаг 4 §5).
# Шлюза (§4.5) ещё нет, а ядро эксперимента отлаживать надо сейчас; это те же
# сорок строк, которые потом послужат для отладки самого шлюза.
#
# Продюсер намеренно ТУПОЙ: равномерные паузы, а не пуассоновский поток.
# Он годится для проверки исполнимости и снятия ВЫВОДов, и НЕ годится для
# измерений — PASTA он нарушает со стороны генератора.
#
#   hack/produce.sh --arm a_debug    --seq 1000 --count 20 --m 4
#   hack/produce.sh --arm a_debug    --seq 2000 --count 10 --dup
#   hack/produce.sh --arm a_wrong_id --seq 3000 --count 5
#
# --seq ОБЯЗАТЕЛЕН. Раньше он умолчанием равнялся 1, и повторный запуск слал
# те же seq с теми же lot_ids: bids_committed_total не рос, duplicate_total
# рос на весь count. Выглядело как поломка дедупликации, а было поломкой
# вызова. Теперь seed генератора берётся из seq — разные окна дают разные
# lot_ids, одинаковые seq дают побитово тот же поток.
#
# CLI Kafka запускается в ОТДЕЛЬНОМ поде (решение 19), а не kubectl exec в
# брокер: брокер наследует KAFKA_HEAP_OPTS=-Xms1024m, и CLI закоммитил бы
# гигабайт в его cgroup; вдобавок /tmp там — 5Mi memory-backed emptyDir.
# Под поднимается один раз: kubectl apply -f deploy/manifests/kafka/kafka-cli.yaml
#
# Переменные: NS, TOPIC, LOTS (по умолчанию = K из Makefile), RATE_MS,
#             CLI_POD, BOOTSTRAP.

set -euo pipefail

NS="${NS:-auction-lab}"
TOPIC="${TOPIC:-bids}"
LOTS="${LOTS:-16000}"          # == K в Makefile: продюсер обязан бить по всей таблице
RATE_MS="${RATE_MS:-0}"
CLI_POD="${CLI_POD:-kafka-cli}"
BOOTSTRAP="${BOOTSTRAP:-auction-cluster-kafka-bootstrap:9092}"

ARM=""; COUNT=100; M=4; T1=5; T2=20; DUP=0; SEQ_START=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --arm)   ARM="$2"; shift 2 ;;
    --count) COUNT="$2"; shift 2 ;;
    --m)     M="$2"; shift 2 ;;
    --t1)    T1="$2"; shift 2 ;;
    --t2)    T2="$2"; shift 2 ;;
    --seq)   SEQ_START="$2"; shift 2 ;;
    --lots)  LOTS="$2"; shift 2 ;;
    --dup)   DUP=1; shift ;;
    *) echo "неизвестный аргумент: $1" >&2; exit 1 ;;
  esac
done

if [[ -z "$ARM" ]]; then
  echo "FATAL: --arm обязателен: воркер отбрасывает сообщения с чужим arm_id" >&2
  exit 1
fi

if [[ -z "$SEQ_START" ]]; then
  echo "FATAL: --seq обязателен." >&2
  echo "       Без него повторный запуск шлёт те же seq, всё уходит в" >&2
  echo "       duplicate_total, и результат неотличим от поломки дедупликации." >&2
  echo "       Держи журнал использованных окон: 1000, 2000, 3000, …" >&2
  exit 1
fi

# Измеряемые армы из матрицы §7.2 этим продюсером не заливаются: он нарушает
# PASTA со стороны генератора и не умеет ни Zipf, ни непересекающиеся диапазоны
# a_ctl_inf. Ряды и строки в lots, помеченные именем измеряемого арма, потом
# неотличимы от настоящих.
case "$ARM" in
  a_ctl_*|a_th_*|a_thk_*|a_m_*|a_k_*)
    if [[ "${FORCE_MEASURED_ARM:-0}" != "1" ]]; then
      echo "FATAL: $ARM — измеряемый арм из матрицы ARCHITECTURE.md §7.2." >&2
      echo "       Этот продюсер даёт равномерный поток без Zipf и без" >&2
      echo "       непересекающихся диапазонов: данные под этим именем будут" >&2
      echo "       неотличимы от настоящего арма. Используй a_debug." >&2
      echo "       Осознанно и всё равно надо: FORCE_MEASURED_ARM=1" >&2
      exit 1
    fi
    echo "ВНИМАНИЕ: заливаю измеряемый арм $ARM по FORCE_MEASURED_ARM=1" >&2
    ;;
esac

if (( M > LOTS )); then
  echo "FATAL: m=$M больше числа лотов ($LOTS): выборка без возврата зациклится" >&2
  exit 1
fi

# --- под с CLI ---------------------------------------------------------------

phase="$(kubectl get pod -n "$NS" "$CLI_POD" -o jsonpath='{.status.phase}' 2>/dev/null || true)"
if [[ "$phase" != "Running" ]]; then
  echo "FATAL: под $CLI_POD в неймспейсе $NS не Running (phase=${phase:-нет пода})." >&2
  echo "       kubectl apply -f deploy/manifests/kafka/kafka-cli.yaml" >&2
  echo "       CLI не запускается внутри брокера намеренно: решение 19." >&2
  exit 1
fi

# --- генератор ---------------------------------------------------------------

gen() {
  awk -v count="$COUNT" -v m="$M" -v t1="$T1" -v t2="$T2" -v arm="$ARM" \
      -v lots="$LOTS" -v dup="$DUP" -v seq0="$SEQ_START" '
    BEGIN {
      srand(seq0);   # seed из --seq: одно окно воспроизводимо, разные окна различны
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

expected_msgs=$(( COUNT * (DUP == 1 ? 2 : 1) ))
expected_commits=$COUNT
expected_dups=$(( DUP == 1 ? COUNT : 0 ))

echo "продюсер: топик=$TOPIC арм=$ARM seq=[$SEQ_START..$((SEQ_START + COUNT - 1))]"
echo "          сообщений=$expected_msgs m=$M lots=$LOTS t1=${T1}ms t2=${T2}ms dup=$DUP"
echo "          ожидание: bids_committed_total += $expected_commits, duplicate_total += $expected_dups,"
echo "                    sum(lots.bid_count) += $(( expected_commits * M ))"

produce() {
  kubectl exec -i -n "$NS" "$CLI_POD" -- \
    bin/kafka-console-producer.sh --bootstrap-server "$BOOTSTRAP" --topic "$TOPIC"
}

if [[ "$RATE_MS" == "0" ]]; then
  gen | produce
else
  # Паузы нужны, когда надо посмотреть на стенд в динамике, а не залить всё
  # одним пакетом.
  gen | while IFS= read -r line; do
          printf '%s\n' "$line"
          sleep "$(awk -v ms="$RATE_MS" 'BEGIN{print ms/1000}')"
        done | produce
fi

echo "готово"