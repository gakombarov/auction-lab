#!/usr/bin/env bash
set -euo pipefail

SELF_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SELF_DIR}/.." && pwd)"

readonly CPUFREQ_ROOT=/sys/devices/system/cpu
readonly INTERVAL_SEC=1

fail() {
  echo "ОШИБКА: $*" >&2
  exit 1
}

usage() {
  echo "Использование: $(basename "$0") <arm_id> <run_id> [--output-root DIR] [--duration SEC]" >&2
  exit 1
}

[ $# -ge 2 ] || usage

ARM_ID="$1"; shift
RUN_ID="$1"; shift

case "${ARM_ID}" in */*|"") fail "arm_id некорректен: '${ARM_ID}'" ;; esac
case "${RUN_ID}" in */*|"") fail "run_id некорректен: '${RUN_ID}'" ;; esac

OUTPUT_ROOT="${REPO_ROOT}/experiments/raw"
DURATION=""

while [ $# -gt 0 ]; do
  case "$1" in
    --output-root)
      [ $# -ge 2 ] || fail "--output-root требует значение"
      OUTPUT_ROOT="$2"; shift 2 ;;
    --duration)
      [ $# -ge 2 ] || fail "--duration требует значение (секунды)"
      DURATION="$2"; shift 2 ;;
    *)
      fail "неизвестный аргумент: $1" ;;
  esac
done

command -v python3 >/dev/null 2>&1 || fail "python3 не найден в PATH"
python3 -c "import pandas, pyarrow" >/dev/null 2>&1 \
  || fail "нужны пакеты pandas и pyarrow (pip install pandas pyarrow)"

shopt -s nullglob
FREQ_PATHS_RAW=("${CPUFREQ_ROOT}"/cpu[0-9]*/cpufreq/scaling_cur_freq)
shopt -u nullglob

if [ ${#FREQ_PATHS_RAW[@]} -gt 0 ]; then
  mapfile -t FREQ_PATHS < <(printf '%s\n' "${FREQ_PATHS_RAW[@]}" | sort -V)
else
  FREQ_PATHS=()
fi

[ ${#FREQ_PATHS[@]} -gt 0 ] \
  || fail "не найдено ни одного .../cpufreq/scaling_cur_freq — запускать на хосте, не в контейнере"

OUT_DIR="${OUTPUT_ROOT}/${ARM_ID}/${RUN_ID}"
OUT_FILE="${OUT_DIR}/host_freq.parquet"
CSV_FILE="${OUT_DIR}/.host_freq.tmp.csv"
mkdir -p "${OUT_DIR}"

SAMPLE_COUNT=0
STOP=0

on_signal() {
  echo "[host-freq-monitor] получен сигнал остановки" >&2
  STOP=1
}
trap on_signal TERM INT

finalize() {
  trap - TERM INT EXIT

  if [ "${SAMPLE_COUNT}" -eq 0 ]; then
    echo "[host-freq-monitor] сэмплы не собраны, ${OUT_FILE} не создан" >&2
    rm -f "${CSV_FILE}"
    return
  fi

  if CSV_PATH="${CSV_FILE}" OUT_PATH="${OUT_FILE}" python3 - <<'PYEOF'
import os
import pandas as pd

csv_path = os.environ["CSV_PATH"]
out_path = os.environ["OUT_PATH"]

dtypes = {
    "cpu": "uint16",
    "ts_unix": "float64",
    "freq_khz": "uint32"
}

df = pd.read_csv(csv_path, dtype=dtypes)
df.to_parquet(out_path, index=False, engine="pyarrow", compression="zstd")
PYEOF
  then
    rm -f "${CSV_FILE}"
    echo "[host-freq-monitor] ${SAMPLE_COUNT} сэмплов → ${OUT_FILE}" >&2
  else
    fail "не удалось сконвертировать в parquet, сырой CSV: ${CSV_FILE}"
  fi
}
trap finalize EXIT

echo "cpu,ts_unix,freq_khz" > "${CSV_FILE}"
exec 3>>"${CSV_FILE}"

echo "[host-freq-monitor] старт: arm=${ARM_ID} run=${RUN_ID} ядер=${#FREQ_PATHS[@]} → ${OUT_FILE}" >&2

TICK=0
START_TIME="${EPOCHREALTIME:-$(date +%s.%N)}"

while [ "${STOP}" -eq 0 ]; do
  TS="${EPOCHREALTIME:-$(date +%s.%N)}"

  for p in "${FREQ_PATHS[@]}"; do
    core="${p#${CPUFREQ_ROOT}/cpu}"
    core="${core%%/*}"
    freq="$(<"${p}")" || continue
    printf '%s,%s,%s\n' "${core}" "${TS}" "${freq}" >&3
  done

  SAMPLE_COUNT=$((SAMPLE_COUNT + ${#FREQ_PATHS[@]}))
  TICK=$((TICK + 1))

  if [ -n "${DURATION}" ] && [ "${TICK}" -ge "${DURATION}" ]; then
    break
  fi

  NOW="${EPOCHREALTIME:-$(date +%s.%N)}"
  SLEEP_FOR=$(awk -v start="${START_TIME}" -v tick="${TICK}" -v interval="${INTERVAL_SEC}" -v now="${NOW}" \
    'BEGIN { diff = (start + tick * interval) - now; print (diff > 0) ? diff : 0 }')

  if [ "${SLEEP_FOR}" != "0" ]; then
    sleep "${SLEEP_FOR}" || true
  fi
done

exec 3>&-