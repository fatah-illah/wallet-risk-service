# Image tags verified on Docker Hub (see docs/PLAN.md, "Pinned versions").

FROM golang:1.27.4-alpine3.24 AS build
WORKDIR /src
ENV CGO_ENABLED=0
COPY go.mod go.sum* ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    go build -trimpath -ldflags="-s -w" -o /out/wallet-risk-service ./cmd/wallet-risk-service

# Alpine rather than scratch: it has busybox wget for the healthcheck.
FROM alpine:3.24.4
RUN addgroup -S -g 10001 app && adduser -S -D -H -u 10001 -G app app
COPY --from=build /out/wallet-risk-service /usr/local/bin/wallet-risk-service
USER 10001:10001
EXPOSE 8081
# Readiness, not liveness: the container is healthy only when /readyz passes, so compose waits
# for the database and Kafka checks (B4, B5). Assumes the default HTTP_PORT.
HEALTHCHECK --interval=10s --timeout=3s --start-period=10s --retries=3 \
    CMD wget -q -T 2 -O /dev/null http://127.0.0.1:8081/readyz || exit 1
ENTRYPOINT ["/usr/local/bin/wallet-risk-service"]
