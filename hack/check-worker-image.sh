#!/usr/bin/env bash
# Локально собранный образ реестра не имеет, значит нет и digest'а манифеста.
# Его неизменяемость держится на двух вещах: неизменяемом теге g<git-sha> и
# сверке `docker image inspect --format {{.Id}}` против imageID пода.
#
#   hack/check-worker-image.sh
#
# Переменные: NS (auction-lab), LOCK (versions.lock).

set -euo pipefail

NS="${NS:-auction-lab}"
LOCK="${LOCK:-versions.lock}"
KUSTOMIZATION="${KUSTOMIZATION:-deploy/manifests/worker/kustomization.yaml}"

tag="$(sed -n 's/^ *newTag: *\(.*\)$/\1/p' "$KUSTOMIZATION" | head -1)"
if [[ -z "$tag" ]]; then
  echo "FATAL: в $KUSTOMIZATION не найден newTag" >&2
  exit 1
fi
if [[ "$tag" == "gPLACEHOLDER" ]]; then
  echo "FATAL: newTag = gPLACEHOLDER — образ не собирали, сначала make worker-image" >&2
  exit 1
fi
if [[ ! "$tag" =~ ^g[0-9a-f]{7,40}$ ]]; then
  echo "FATAL: newTag=$tag не похож на g<git-sha>: тег обязан быть неизменяемым" >&2
  exit 1
fi

# Docker minikube: образ обязан лежать в демоне САМОГО minikube, иначе при
# imagePullPolicy: Never под уйдёт в ErrImageNeverPull.
local_id="$(docker image inspect --format '{{.Id}}' "worker:$tag" 2>/dev/null || true)"
if [[ -z "$local_id" ]]; then
  echo "FATAL: образа worker:$tag нет в текущем docker-демоне." >&2
  echo "       Для minikube: eval \$(minikube docker-env) перед сборкой." >&2
  exit 1
fi

if [[ -f "$LOCK" ]]; then
  locked="$(sed -n "s|^worker[[:space:]]\+worker:$tag[[:space:]]\+\(sha256:[0-9a-f]*\)$|\1|p" "$LOCK" | head -1)"
  if [[ -z "$locked" ]]; then
    echo "FATAL: в $LOCK нет записи для worker:$tag" >&2
    exit 1
  fi
  if [[ "$locked" != "$local_id" ]]; then
    echo "FATAL: Id образа разошёлся с $LOCK" >&2
    echo "  lock:   $locked" >&2
    echo "  docker: $local_id" >&2
    exit 1
  fi
fi

pods="$(kubectl get pods -n "$NS" -l app.kubernetes.io/name=worker \
        -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.status.containerStatuses[0].imageID}{"\n"}{end}' 2>/dev/null || true)"
if [[ -z "$pods" ]]; then
  echo "OK: worker:$tag = $local_id (подов нет, сверка с кластером пропущена)"
  exit 0
fi

fail=0
while read -r name image_id; do
  [[ -z "$name" ]] && continue
  # imageID пода — digest, которым разрешился пулл; для локального образа это
  # тот же Id, иногда с префиксом docker://.
  normalized="${image_id#docker://}"
  if [[ "$normalized" != "$local_id" ]]; then
    echo "FATAL: под $name бежит на $normalized, а не на $local_id" >&2
    fail=1
  fi
done <<<"$pods"

(( fail == 0 )) || exit 1
echo "OK: все поды воркера бегут на worker:$tag = $local_id"
