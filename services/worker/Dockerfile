FROM golang:1.27.0-bookworm AS builder

WORKDIR /app

COPY go.work go.work.sum ./
COPY pkg/ ./pkg/
COPY services/gateway/go.mod  services/gateway/go.sum  ./services/gateway/
COPY services/observer/go.mod services/observer/go.sum ./services/observer/
COPY services/worker/go.mod   services/worker/go.sum   ./services/worker/

WORKDIR /app/services/worker
RUN go mod download

COPY services/worker/ ./

ARG GIT_SHA="unknown"
RUN CGO_ENABLED=0 go build \
    -trimpath \
    -ldflags="-s -w -X main.gitSHA=${GIT_SHA}" \
    -o /bin/worker \
    .

FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab

WORKDIR /

COPY --from=builder /bin/worker /worker

EXPOSE 9091

USER 65532:65532

ENTRYPOINT ["/worker"]