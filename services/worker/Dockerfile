# Контекст сборки — КОРЕНЬ репозитория: воркспейс подтягивает go.mod/go.sum
# всех участников go.work, иначе `go mod download` не разрешит граф.
#
#   docker build -f services/worker/Dockerfile --build-arg GIT_SHA=$(git rev-parse --short HEAD) -t worker:g$(git rev-parse --short HEAD) .
#
# Проще — через `make worker-image`: там же и проверка чистоты рабочего дерева.

# Образ сборщика по тегу — долг §4.12. Запинить листовым digest'ом:
#   docker manifest inspect golang:1.27.0-bookworm | jq -r '.manifests[]|select(.platform.architecture=="amd64" and .platform.os=="linux").digest'
# и подставить сюда как BUILDER_IMAGE=golang:1.27.0-bookworm@sha256:<leaf>.
# Сравнивать с листом, не с подманифестом — грабли §4.4.
ARG BUILDER_IMAGE=golang:1.27.0-bookworm

FROM ${BUILDER_IMAGE} AS builder

WORKDIR /app

COPY go.work go.work.sum ./
COPY pkg/ ./pkg/
COPY services/gateway/go.mod  services/gateway/go.sum  ./services/gateway/
COPY services/observer/go.mod services/observer/go.sum ./services/observer/
COPY services/worker/go.mod   services/worker/go.sum   ./services/worker/

WORKDIR /app/services/worker
RUN go mod download

COPY services/worker/ ./

# GIT_SHA без дефолта: сборка обязана падать, а не выпускать неидентифицируемый
# образ. Прецедент 2026-09-07: пустой GIT_SHA дал образ `worker:g`, который
# нечем сверить с env.json.
ARG GIT_SHA
RUN test -n "${GIT_SHA}" \
    || (echo "FATAL: GIT_SHA пуст — образ был бы неидентифицируем" >&2 && exit 1)
RUN test "${GIT_SHA}" != "unknown" \
    || (echo "FATAL: GIT_SHA=unknown — подставьте настоящий sha" >&2 && exit 1)

# -X main.gitSHA требует, чтобы символ существовал в исходнике: по
# несуществующему символу линкер молча ничего не делает. Символ объявлен в
# main.go, процесс падает при пустом значении.
RUN CGO_ENABLED=0 go build \
    -trimpath \
    -ldflags="-s -w -X main.gitSHA=${GIT_SHA}" \
    -o /bin/worker \
    .

# Digest листовой, для linux/amd64. При обновлении перезаписать и здесь,
# и в versions.lock.
FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab

WORKDIR /

COPY --from=builder /bin/worker /worker

EXPOSE 9091

USER 65532:65532

ENTRYPOINT ["/worker"]
