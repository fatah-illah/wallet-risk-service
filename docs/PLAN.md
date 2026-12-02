# wallet-risk-service — Plan

A Go service that consumes wallet events from
[wallet-ledger-api](https://github.com/fatah-illah/wallet-ledger-api), applies risk rules, and
stores alerts in its own PostgreSQL. Demonstrates event-driven patterns used in banking/fintech
backends: a transactional outbox on the producer side, an idempotent at-least-once consumer,
offsets committed only after the database, retry with a dead-letter topic for poison messages,
rules as pure functions, and a crash/restart test that proves nothing is lost or duplicated.

The event contract is [`docs/events.md`](events.md).

No live hosting: `docker compose up --build` runs everything locally, including wallet-ledger-api.

---

## 1. Working rules

1. **Small numbered steps.** One step at a time (Section 6). Each step ends with `go test ./...`
   green (from B2 on) plus manual verify commands, then work stops for review.
2. **The author does all git work.** Tooling never runs `git add/commit/push` and never adds
   `Co-Authored-By` lines.
3. **Secrets never in the repo.**
   - Both DB passwords (owner for migrations, least-privilege role for the app) come from
     environment variables. Startup fails if either is blank or if the app user equals the owner,
     and the error never includes the value.
   - `.env` is git-ignored; only `.env.example` with **blank values** is committed.
   - CI has a secret-scan job (`scripts/check-no-private-keys.sh`, the same script as
     wallet-ledger-api) that fails if any file contains a PEM private-key header.
4. **Verify exact versions before pinning.** Before pinning any Go version, module, tool, GitHub
   Action or Docker image, confirm that **that exact version exists**, not just the major:
   - Go toolchain: `go.dev/dl/?mode=json`
   - Go modules and tools: `proxy.golang.org/<module>/@v/list` (and pkg.go.dev)
   - GitHub Actions: `git ls-remote --tags https://github.com/<owner>/<action>`; **pinned by full
     commit SHA with a version comment** (`uses: actions/checkout@<sha> # vX.Y.Z`), as in
     wallet-ledger-api
   - Docker images: registry API, e.g. `hub.docker.com/v2/repositories/library/<image>/tags/<tag>`
5. **One Postgres image tag everywhere.** docker compose, Testcontainers and CI use the same tag,
   written once in `compose.yaml` and read from there by the tests. It is the same tag as
   wallet-ledger-api.
6. **No test hooks in production code.** Failure points are reached by wrapping interfaces in
   tests, never by flags, build tags or `if testing` branches in the service.
7. **Neutral wording, English everywhere.** Docs, logs, errors and comments say what the code
   does, without marketing language.

## 2. Pinned versions

Each exact version is verified against its official registry (rule 4) in the step that first
uses it, and recorded here with the date.

| Component | Version | Notes |
|---|---|---|
| Go | **1.27.4** | Latest stable on `go.dev/dl/?mode=json` (verified 2026-12-02). `go 1.27.4` in `go.mod`; no `toolchain` line, since it would equal the `go` line and `go mod tidy` removes it |
| franz-go (`github.com/twmb/franz-go`) | verified in B5 | Kafka client: pure Go (no cgo), manual offset commits, partition pause/resume |
| pgx (`github.com/jackc/pgx/v5`) | verified in B4 | PostgreSQL driver and pool |
| goose (`github.com/pressly/goose/v3`) | verified in B4 | Migrations, embedded in the binary |
| `prometheus/client_golang` | verified in B8 | `/metrics` |
| testcontainers-go | verified in B4 | Postgres and Kafka modules |
| golangci-lint | **v2.15.0** | proxy.golang.org + GitHub tag (verified 2026-12-02). Release binary built with go1.27.0 (checked with `go version -m`), so it accepts `go 1.27.4`. `make lint` runs it with `go run`; CI uses the release binary |
| govulncheck (`golang.org/x/vuln`) | **v1.10.0** | proxy.golang.org (verified 2026-12-02); `make vuln` |
| Go builder image | **`golang:1.27.4-alpine3.24`** | Docker Hub (verified 2026-12-02) |
| Runtime image | **`alpine:3.24.4`** | Docker Hub, latest 3.24 patch (verified 2026-12-02). Alpine rather than scratch so the B3 healthcheck can use `wget` |
| PostgreSQL | **`postgres:18.7-alpine`** | Same tag as wallet-ledger-api (verified there 2026-12-01); re-checked in B4 |
| Kafka | `apache/kafka` (official image), verified in B5 | Single broker in KRaft mode |
| GitHub Actions | `actions/checkout` **v7.0.1** `3d3c42e5aac5ba805825da76410c181273ba90b1`; `actions/setup-go` **v7.1.0** `d8cbb8045d7f43706b9177cceb36c1f91a6644d5`; `golangci/golangci-lint-action` **v9.3.0** `ba0d7d2ec06a0ea1cb5fa41b2e4a3ab91d21278a` | `git ls-remote` (verified 2026-12-02). The golangci-lint-action tag is annotated, so the pinned SHA is the commit it points to (`v9.3.0^{}`), not the tag object |

### Why these libraries
- **franz-go** over confluent-kafka-go: no cgo or librdkafka, so builds are static and CI
  is simple. It gives direct control over when offsets are committed and can pause single
  partitions, both of which the design relies on (Section 4).
- **pgx** directly, no ORM: every statement is visible, as with the ledger's `JdbcClient`.
- **Standard library first:** `log/slog` for JSON logs and `net/http` with method patterns for the
  router. No web framework.

## 3. Architecture

```
wallet-ledger-api                         wallet-risk-service
┌───────────────────────────┐            ┌──────────────────────────────────────────┐
│ posting tx:               │            │ consumer (group wallet-risk-service)     │
│   journal + outbox row    │            │   decode + validate (events.md)          │
│ outbox publisher ─────────┼─► Kafka ──►│   one DB tx:                             │
└───────────────────────────┘ wallet.    │     processed_events (PK eventId)        │
                              transfers  │     wallet_activity                      │
                                         │     alerts  ◄── rules (pure functions)   │
                                         │   commit offset after DB commit          │
                                         │   poison ──► wallet.transfers.dlq        │
                                         │ HTTP :8081                               │
                                         │   GET /api/v1/alerts…  /metrics          │
                                         │   /healthz  /readyz                      │
                                         └───────────────┬──────────────────────────┘
                                                         ▼
                                                 PostgreSQL (own instance)
```

- **Module:** `github.com/fatah-illah/wallet-risk-service`, one binary in `cmd/wallet-risk-service`,
  packages under `internal/` by concern: `config`, `httpserver` (server, timeouts, request ids,
  health endpoints), `event` (decode/validate the contract), `consumer`, `rules`, `store`, `api`,
  `metrics`.
- **Stack:** franz-go, pgx v5, goose (embedded migrations), `log/slog` JSON logs,
  `prometheus/client_golang`, standard library `net/http`.

## 4. Design decisions

| # | Decision |
|---|---|
| Producer side (final) | The outbox lives in wallet-ledger-api (Steps A1, A2). Topic `wallet.transfers`; key = source wallet id; delivery at least once; consumers dedupe by `eventId`; events carry no personal data. Contract: [`events.md`](events.md). |
| Consumer idempotency | Table `processed_events (event_id PRIMARY KEY, event_type, processed_at)`. For each event, the consumer inserts its `processed_events` row **in the same DB transaction** as its `wallet_activity` row and any alerts. If the insert hits the PK (a redelivery), the transaction is rolled back, nothing else is written, and the offset is committed. **Why:** the dedup record and the effects commit or roll back together, so a crash at any point leaves either both or neither. A separate dedup cache could disagree with the DB. |
| Offset commits | Auto-commit is off. An offset is committed **only after the DB transaction for that message has committed** (or after the DLQ write is acknowledged). **Why:** a crash between the DB commit and the offset commit causes a redelivery, which the PK absorbs. Committing first would lose the event if the crash came before the DB commit. This is what makes at-least-once delivery + dedup add up to processing each event exactly once in effect. |
| Message handling | As in [`events.md`](events.md) Section 4. Unknown fields are ignored; an unknown `eventType` with a supported version is recorded in `processed_events`, skipped and counted. Invalid JSON, a missing or wrongly typed required field, or an unsupported `schemaVersion` is a poison message and goes straight to the DLQ. |
| Infrastructure errors | DB unavailable, Kafka produce failure (including the DLQ write) and timeouts **never send a message to the DLQ**. They are retried **indefinitely** with exponential backoff and full jitter, capped at **30 s**. While retrying, the affected partition is **paused**, and `/readyz` reports not ready until the error clears. **Why:** an outage is not the message's fault. Dead-lettering during an outage would drain valid events out of the main flow and break each wallet's order. |
| DLQ | Topic `wallet.transfers.dlq`. Only for poison messages: those above (sent immediately), or a processing error that still fails after **5 attempts while the DB is healthy** (backoff with jitter between attempts). The DLQ message keeps the original key and value, and adds headers for the error, the attempt count, and the original topic, partition and offset. The original offset is committed only after the DLQ write is acknowledged. **Accepted trade-off:** while a message is retrying, its partition is blocked. That is the cost of keeping each wallet's events in order. |
| Rules as pure functions | Each rule is `func(ev Event, hist History, cfg Config) []AlertCandidate`, with no I/O, clock or randomness. The consumer loads the history, calls the rules and writes the results. **Why:** rules are unit-tested as plain table tests, with no DB or Kafka, and replaying the same input always gives the same alerts. |
| Rule history | Table `wallet_activity (event_id PK, wallet_id, kind TOPUP/TRANSFER_OUT, amount, occurred_at)`, written in the same transaction as `processed_events`. For each event the consumer loads the wallet's activity, and its recent alerts per rule, within the longest rule window around `occurredAt`. Windows use **event time** (`occurredAt`), not processing time, so an event that arrives slightly late (see `occurredAt` in events.md) still falls into the right window. An hourly job deletes rows older than 24 h. A wallet's top-ups and outgoing transfers share its Kafka key, so the history for a wallet is built in order on one partition. |
| v1 rules | Thresholds come from config. **LARGE_TRANSFER:** a single transfer ≥ 10,000,000 IDR. **VELOCITY:** ≥ 5 outgoing transfers from one wallet within 10 minutes. **TOPUP_THEN_DRAIN:** the outgoing transfers from a wallet within 15 minutes after a top-up add up to ≥ 80% of that top-up. |
| Repeat alerts | `alerts` has `UNIQUE (rule, event_id)`, so a redelivered event can never create a second alert. VELOCITY and TOPUP_THEN_DRAIN raise **at most one alert per wallet per rule per window** (a burst of 20 transfers gives one VELOCITY alert). LARGE_TRANSFER raises an alert for every matching transfer. |
| Schema | `processed_events`; `alerts (id UUIDv7, rule, wallet_id, event_id, amount, details jsonb, occurred_at, created_at)`, where `details` holds only ids and numbers (e.g. the counted transfer ids, the window, the top-up id); `wallet_activity`. All times are `timestamptz` in UTC. Amounts are `BIGINT` whole rupiah, `int64` in Go, never floats. |
| Database roles | **Two roles**, as in wallet-ledger-api. goose migrates as the **owner**. The service connects as a **least-privilege app role** with `SELECT, INSERT` on its tables and `DELETE` only on `wallet_activity` (the pruning job). `alerts` and `processed_events` are append-only: no `UPDATE`, `DELETE` or `TRUNCATE` for the app. **Rule:** every later migration that adds a table also grants the app only what it needs on it. |
| Crash-point tests | The alert store (the DB transaction) and the offset committer are **interfaces**. Tests wrap them to stop the consumer **after the DB commit but before the offset commit**, or **before the DB commit**, then start a new consumer on the same group and check the outcome. No test-only code in the service (working rule 6). |
| Ports and health | One HTTP server on `:8081` (wallet-ledger-api uses `:8080`) for the API, `/metrics`, `/healthz` and `/readyz`. `/healthz` (liveness) returns 200 while the process is running. `/readyz` returns 503 if the DB ping fails, Kafka can't be reached, or any partition is paused for an infrastructure error. |
| Topics | Broker auto-create is off. A one-shot `kafka-init` container in compose creates `wallet.transfers` (6 partitions) and `wallet.transfers.dlq` (1 partition), replication factor 1 locally. Consumer group `wallet-risk-service`; a new group starts from `earliest`. |
| Alerts API | Read-only. `GET /api/v1/alerts?walletId=&rule=&cursor=&limit=` (keyset pagination on `(created_at, id)`, newest first, opaque cursor, `limit` 1–100, default 20) and `GET /api/v1/alerts/{id}`. Errors are RFC 9457 ProblemDetail with a stable `code`. **No authentication:** the API is for local or internal use only, and alerts hold no personal data (stated in the README). |
| Metrics | Prometheus at `/metrics`: events processed by type and outcome (processed, duplicate, skipped unknown type, DLQ), alerts by rule, processing latency, retries, paused partitions, and consumer lag. |
| IDs | UUIDv7 for alert ids. |

## 5. Engineering

- **Structure:** see Section 3. `cmd/` holds only wiring; logic lives in `internal/`.
- **Logging:** `log/slog` JSON to stdout. Every consumer log line carries `eventId`, `eventType`,
  partition and offset. Every HTTP log line carries `X-Request-Id`, which is echoed in the
  response. Event values are never logged whole.
- **Tests:** written in the same step as the code. Table-driven unit tests for decoding and the
  rules. Integration tests with Testcontainers (Postgres and Kafka). Separate steps for the retry/DLQ
  tests and the crash/restart test.
- **CI (GitHub Actions):** `gofmt` check, `go vet`, golangci-lint, `go test -race ./...`
  (Testcontainers), govulncheck, and the private-key scan. B9 adds an end-to-end job: a throwaway
  `.env` with random passwords, `docker compose up --build --wait`, `scripts/e2e.sh`, `docker
  compose logs` on failure, always `docker compose down -v`. No GitHub secrets. Every Action is
  pinned by full commit SHA with a version comment.
- **Docker:** multi-stage build (Go builder → minimal runtime image, exact tags), static binary,
  non-root user, healthcheck on `/readyz`. Compose starts the service only after Postgres is
  healthy and `kafka-init` has completed.

## 6. Steps

Each step is done when its checks pass. Then work stops for review and the author's commit.

### In wallet-ledger-api (not built yet)

| # | Step | Key verification |
|---|---|---|
| A1 | Outbox table: one row per event, written **in the same transaction** as the top-up or transfer posting. It holds the event id (UUIDv7), type, key (source wallet id), JSON value per [`events.md`](events.md), and published status. The app role gets only what the publisher needs. | A rolled-back posting leaves no outbox row; each committed posting leaves exactly one |
| A2 | Outbox publisher: polls unpublished rows in order, sends them to `wallet.transfers` with the wallet id as key, and marks them published after the broker acknowledges. A crash between send and mark republishes the row (at least once; consumers dedupe by `eventId`). | Events appear on the topic with the right key and shape; stopping Kafka delays them without losing any |

B2–B8 test with events their tests publish straight to Kafka, following events.md. B9 and B10
need A1 and A2 merged, since they run the real ledger.

### In wallet-risk-service

| # | Step | Key verification |
|---|---|---|
| B1 | `docs/PLAN.md`, `docs/events.md`, `.gitignore` | Read both docs; `git status` shows `.idea/` is ignored |
| B2 | Go module skeleton, Dockerfile, GitHub Actions CI (gofmt, vet, golangci-lint, `go test -race`, govulncheck, private-key scan; Actions pinned by SHA) | `go build ./...`, `go test ./...`; push a branch → green; a file containing `BEGIN PRIVATE KEY` → red |
| B3 | Config from env (fail fast on missing or invalid values, secrets redacted), `.env.example`, `slog` JSON logging, `X-Request-Id`, `/healthz` and `/readyz` with pluggable readiness checks, Dockerfile `HEALTHCHECK` on `/readyz` | Missing DB password → startup error without the value; `curl :8081/healthz` → 200; the redaction test fails if any redaction path is removed |
| B4 | Postgres `18.7-alpine` in compose, goose migrations as owner, least-privilege app role, Testcontainers base test, same-image-tag check, DB readiness check | Tables exist; the app role can't `UPDATE`/`DELETE` `alerts` or `processed_events`; tests green |
| B5 | Kafka in compose + `kafka-init`; consumer: decode/validate per events.md, `processed_events` dedup in the same transaction, offset committed after the DB commit | Publishing the same event twice → one `processed_events` row; unknown `eventType` → skipped and counted |
| B6 | Rules as pure functions (LARGE_TRANSFER, VELOCITY, TOPUP_THEN_DRAIN), `wallet_activity`, repeat-alert limits, pruning job | Table tests for each rule, including out-of-order `occurredAt`; a burst of 20 transfers → one VELOCITY alert |
| B7 | Retry with backoff, partition pause/resume, readiness while retrying, DLQ for poison messages | Invalid JSON → DLQ with headers, no retries; DB stopped → no DLQ writes, `/readyz` 503, processing resumes when the DB returns |
| B8 | Read-only alerts API (keyset pagination, filters, ProblemDetail) + Prometheus metrics | Walk pages with no duplicates or gaps; `/metrics` shows processed and alert counters |
| B9 | End-to-end compose: wallet-ledger-api built from its Git URL **pinned to a commit SHA or tag** (never `main`), its Postgres, Kafka + `kafka-init`, this service's Postgres, this service. `scripts/e2e.sh` (bash + curl only) makes top-ups and transfers through the ledger API and checks the alerts API. CI end-to-end job. | Fresh clone → `cp .env.example .env` → `docker compose up --build --wait` → `scripts/e2e.sh` passes |
| B10 | Crash/restart test. **Go:** wrapped store/committer interfaces stop the consumer after the DB commit but before the offset commit (redelivery → no duplicate row or alert), and before the DB commit (redelivery → the event is processed, nothing lost). **Script:** about 500 top-ups and transfers through the ledger while the service container is killed with `docker kill -s KILL` 3 times and restarted. Then a batch of already-processed events is republished. | Distinct processed `eventId`s = outbox event count; no duplicate alerts; the republished batch changes nothing. **Proven able to fail:** with the offset committed before the DB commit, the test detects lost events |
| B11 | README (run, architecture diagram, design decisions, no-auth note) + GitHub Codespaces dev container, modelled on wallet-ledger-api's `.devcontainer/` | A fresh Codespace starts the stack and `scripts/e2e.sh` passes |

## 7. Out of scope / future work

Authentication on the alerts API, Schema Registry / Avro / Protobuf, Kafka transactions and
exactly-once semantics, an alert workflow (acknowledge, assign, resolve), actions back on the
ledger (such as freezing a wallet automatically), ML-based or user-configurable rules, event types
beyond `TransferCompleted` and `TopUpCompleted`, Grafana dashboards, live hosting, multiple
currencies, and multi-broker Kafka.
