# wallet-risk-service

[![CI](https://github.com/fatah-illah/wallet-risk-service/actions/workflows/ci.yml/badge.svg)](https://github.com/fatah-illah/wallet-risk-service/actions/workflows/ci.yml)
[![Open in GitHub Codespaces](https://github.com/codespaces/badge.svg)](https://codespaces.new/fatah-illah/wallet-risk-service?quickstart=1)

A Go service that reads the wallet events of
[wallet-ledger-api](https://github.com/fatah-illah/wallet-ledger-api) from Kafka, applies three
risk rules to them, and stores the alerts in its own PostgreSQL, where a read-only HTTP API serves
them.

The two services share only the event contract, [`docs/events.md`](docs/events.md). The ledger
writes one outbox row in the same transaction as each top-up or transfer, and a single publisher
sends the rows to the Kafka topic `wallet.transfers`, keyed by the source wallet. This service
consumes the topic at least once, deduplicates by `eventId`, records each event and its alerts in
one database transaction, and commits the Kafka offset only after that transaction. Records it
can't process go to a dead-letter topic; database outages are retried, never dead-lettered.

- [How it works](#how-it-works)
- [Guarantees and how each is tested](#guarantees-and-how-each-is-tested)
- [Rules](#rules)
- [Run it](#run-it): [try it in your browser](#try-it-in-your-browser), [dev stack](#dev-stack),
  [end-to-end stack](#end-to-end-stack)
- [Configuration](#configuration)
- [Testing](#testing)
- [Design decisions](#design-decisions)
- [Limitations and out of scope](#limitations-and-out-of-scope)

## How it works

### The flow

```mermaid
flowchart LR
    subgraph ledger["wallet-ledger-api"]
        tx["Top-up or transfer:<br/>one DB transaction writes<br/>journal + outbox row"]
        outbox[("outbox_events")]
        pub["Single publisher<br/>idempotent producer, acks=all"]
        tx --> outbox --> pub
    end

    topic[["Kafka: wallet.transfers<br/>6 partitions<br/>key = source wallet id"]]
    pub --> topic

    subgraph risk["wallet-risk-service"]
        workers["Consumer group member<br/>one worker per partition,<br/>one record at a time"]
        api["Alerts API :8081<br/>GET /api/v1/alerts"]
    end
    topic --> workers

    db[("PostgreSQL<br/>processed_events<br/>wallet_activity<br/>alerts")]
    dlq[["Kafka: wallet.transfers.dlq"]]

    workers -->|"one transaction per event,<br/>then the offset commit"| db
    workers -->|"poison message, or a processing<br/>error on all 5 attempts"| dlq
    db --> api
```

All of a wallet's top-ups and outgoing transfers carry its id as the key, so they land on one
partition and one worker handles them in the order they were published. A worker that has to
retry pauses only its own partition.

### Handling one event

```mermaid
flowchart TD
    rec["Record from the partition's queue"] --> dec{"Decode and validate<br/>(docs/events.md)"}
    dec -->|"invalid: poison"| dlq["Write to the DLQ<br/>with error headers"]
    dec -->|valid| begin["BEGIN"]
    begin --> dedup{"INSERT processed_events<br/>ON CONFLICT (event_id) DO NOTHING"}
    dedup -->|"already there: a redelivery"| commit
    dedup -->|"new, unknown eventType"| commit
    dedup -->|new| activity["INSERT wallet_activity"]
    activity --> history["Load the wallet's activity and alerts<br/>within ± the longest rule window"]
    history --> rules["Rules: pure functions of<br/>(event, history, recent alerts, config)"]
    rules --> alerts["INSERT alerts<br/>UNIQUE (rule, event_id)"]
    alerts --> commit["COMMIT"]
    commit --> offset["Commit the Kafka offset"]
    dlq -->|"after the broker acknowledges"| offset

    begin -.->|"database unreachable or timing out:<br/>infrastructure error"| retry["Pause the partition, back off<br/>(full jitter, up to 30 s), retry the<br/>same record; /readyz returns 503"]
    retry -.-> begin
    begin -.->|"any other error, all 5 attempts"| dlq
```

The offset is committed after the database commit, or after the DLQ write has been acknowledged,
never before. A crash between the two makes Kafka deliver the record again, and the
`processed_events` primary key turns it into a no-op. While records are waiting in the queue, a
worker commits after up to 100 of them rather than after each one.

## Guarantees and how each is tested

| Guarantee | How it is tested, with the numbers from the latest runs |
|---|---|
| **At least once, with dedup:** an event delivered twice is recorded once and raises its alerts once | `TestSameEventIDTwiceIsStoredOnce`: one event published twice gives 1 `processed_events` row. `TestRedeliveredEventRaisesNoDuplicateAlert`: a transfer published 3 times, the third copy to a later member of the group, gives 1 alert. `scripts/crash.sh` copies 120 already-processed records back onto the topic (20 from each of the 6 partitions): the service counts all 120 as duplicates, and `processed_events`, `alerts` and the `recorded` metric stay unchanged |
| **Per-wallet order:** a wallet's events are processed in the order the ledger published them | The Kafka key is the source wallet id, and each partition has one worker that handles one record at a time. VELOCITY and TOPUP_THEN_DRAIN alerts depend on the order of a wallet's events, so `scripts/crash.sh` uses them as the check: the same 500-request plan, run once clean and once with 3 kills, must give the same alerts field by field (45 = 45 and 46 = 46 in the last two runs from a fresh stack). The rules also tolerate events that arrive out of `occurredAt` order (`TestVelocity`, `TestTopUpThenDrain` have out-of-order cases) |
| **No loss or duplicates across crashes** | Go (`internal/consumer/crash_test.go`): the store and offset committer are wrapped so the consumer "dies" (a) after the DB commit but before the offset commit: the restarted member skips the redelivered records as duplicates, with no second row or alert; (b) before the DB commit: the restarted member records the event. With the offset committed before the DB transaction (a temporary edit of the worker), (b) fails with `event … was lost`. Script: `scripts/crash.sh` sends 500 top-ups and transfers through the ledger while `docker kill -s KILL` stops the service 3 times. After each of the last two runs from a fresh stack: 1000 ledger outbox events, 1000 distinct `eventId`s in `processed_events` (the same set), no `(rule, eventId)` twice, 0 DLQ records |
| **Infrastructure errors never reach the DLQ** | `TestPostgresOutageRetriesWithoutDLQAndLosesNothing` runs the whole service against real PostgreSQL and Kafka: 20 events, PostgreSQL stopped, 20 more events. During the outage `/readyz` is 503 naming `postgres` and `consumer` and the DLQ is empty; after PostgreSQL returns, all 40 are recorded once and the DLQ is still empty. With infrastructure errors sent to the DLQ instead, the same test finds 20 records in the DLQ and 20 events lost ([`PLAN.md`](docs/PLAN.md), B7). `TestDLQWriteFailureLeavesTheOffsetUncommitted`: a failing DLQ write is retried and its offset stays uncommitted |
| **Append-only tables, least-privilege role** | The service connects as `walletrisk_app`, which has `SELECT` and `INSERT` on its tables and `DELETE` only on `wallet_activity` (the pruning job). `TestAppRolePrivileges` checks that it can't `UPDATE`, `DELETE` or `TRUNCATE` `alerts` or `processed_events`, can't `UPDATE` or `TRUNCATE` `wallet_activity`, and can't create or drop tables, temp tables, functions, indexes or roles. Triggers reject `UPDATE`, `DELETE` and `TRUNCATE` on `alerts` and `processed_events` for the owner too (the same test). Migrations run as the owner; startup fails if the two roles or their passwords are the same |

`scripts/crash.sh` has one limitation. The service commits as soon as a partition's queue is empty,
so a random SIGKILL rarely lands with records still uncommitted. After the last restart in these
runs the service skipped 0 redelivered records, so the script shows that kills lose and duplicate
nothing. The Go tests are what force the two exact crash points.

## Rules

Thresholds are configurable (see [Configuration](#configuration)); the defaults are shown. Windows
use event time (`occurredAt`), and every window boundary is inclusive.

| Rule | Raised when | Window | Repeat limit |
|---|---|---|---|
| `LARGE_TRANSFER` | A transfer of at least **10,000,000** IDR | none | Every matching transfer |
| `VELOCITY` | At least **5** outgoing transfers of a wallet within a window that holds the current one | **10 min** | One per wallet within 10 min of an earlier `VELOCITY` alert (either side): a burst of 20 gives one alert, raised by the 5th |
| `TOPUP_THEN_DRAIN` | Outgoing transfers within the window after a top-up add up to at least **80%** of it | **15 min** after the top-up | One per wallet within 15 min of an earlier `TOPUP_THEN_DRAIN` alert (either side) |

`alerts` also has `UNIQUE (rule, event_id)`, so a redelivered event can never add a second alert.
Each alert's `details` holds only ids and numbers (counts, sums, the threshold, the window). The
full definitions are in [`docs/PLAN.md`](docs/PLAN.md), "v1 rules" and "Repeat alerts".

- Event contract: [`docs/events.md`](docs/events.md)
- Alerts API (endpoints, pagination, errors, examples): [`docs/api.md`](docs/api.md)

## Run it

### Try it in your browser

The repository has a dev container for GitHub Codespaces. It runs the end-to-end stack:
wallet-ledger-api, both databases, Kafka and this service.

1. Click **Open in GitHub Codespaces** above and create the codespace.
2. If VS Code asks whether you trust the authors of the files in this folder, choose to trust
   them. In Restricted Mode VS Code turns off tasks, debugging and some extensions.
3. Wait for the start-up to finish. The first start builds both services, the ledger from its
   pinned commit, which takes a few minutes. The terminal shows `Stack ready` when it's done.
4. Open the **Ports** tab:

   | Port | What it is |
   |---|---|
   | 8080 | wallet-ledger-api. Opening it shows the ledger's Swagger UI, where you can register, open wallets, top up and transfer |
   | 8081 | This service. Add `/api/v1/alerts` to the URL for the alerts, or `/metrics` for the Prometheus metrics |

   Forwarded ports are private to your GitHub account unless you change their visibility.
5. In the terminal, run the end-to-end check (a few seconds):

   ```bash
   bash scripts/e2e.sh
   ```

   and, if you like, the crash/restart check (about 5 minutes):

   ```bash
   bash scripts/crash.sh
   ```

   `docker compose` already uses both compose files in the codespace (`COMPOSE_FILE` is set), so
   `docker compose ps` or `docker compose logs -f wallet-risk-service` work as they are.
6. When you're done, stop the codespace (Command Palette → **Codespaces: Stop Current Codespace**)
   or delete it from [github.com/codespaces](https://github.com/codespaces). A running codespace
   uses your Codespaces quota; an idle one stops after the timeout set on your account (30 min by
   default).

What the dev container does (`.devcontainer/`):

- **Image:** `mcr.microsoft.com/devcontainers/go:2.3.7-1.27-bookworm` (Go 1.27.4, the version in
  `go.mod`), with the `docker-in-docker` feature `4.1.3`.
- **On create:** `create-env.sh` writes `.env` from `.env.example` with random passwords for both
  services' database roles and the ledger's admin, and a PKCS#8 RSA key for the ledger's tokens.
  It prints no value and leaves an existing `.env` alone.
- **On every start:** `start-stack.sh` waits for Docker and runs `docker compose up --build -d
  --wait`. Postgres and Kafka keep running across it; the two built services are recreated.
- **Ports:** 8080 and 8081 are forwarded. PostgreSQL and Kafka are not published, and their ports
  are set to be ignored.
- **Machine:** `hostRequirements` asks for 2 cores, 8 GB of memory and 32 GB of storage, the
  smallest Codespaces machine. Running, the stack uses about 1.1 GB: the ledger about 600 MiB, Kafka
  350 to 390 MiB, the two PostgreSQL instances 45 to 80 MiB each, and this service about 8 MiB
  (`docker stats` after `scripts/e2e.sh`). Its runtime images take about 1.8 GB and the Go dev
  image 2.55 GB; the build stages and caches add to that. More cores make the first build
  faster.

### Dev stack

This service with its PostgreSQL and Kafka, without the ledger. Needs Docker with Compose v2.

```bash
cp .env.example .env
# Fill in POSTGRES_PASSWORD and POSTGRES_APP_PASSWORD with two different values,
# e.g. from: openssl rand -hex 24
docker compose up --build --wait
curl -s localhost:8081/readyz
curl -s localhost:8081/api/v1/alerts
```

With no ledger, events reach it only if you publish them yourself. The two examples of
[`docs/events.md`](docs/events.md), a 15,000,000 top-up and then a 12,500,000 transfer from the same
wallet, raise a `LARGE_TRANSFER` and a `TOPUP_THEN_DRAIN` alert:

```bash
key=01a1f3e0-5a2c-7d41-8b6e-3c9f0a7d2e55
{
  echo "$key|"'{"eventId":"01a235cd-b12b-7f02-a4d8-91e6c3b05a7f","eventType":"TopUpCompleted","schemaVersion":1,"occurredAt":"2026-12-02T08:10:02.395Z","walletId":"01a1f3e0-5a2c-7d41-8b6e-3c9f0a7d2e55","payload":{"topUpId":"01a235cd-b11b-7c3e-9a51-6f0d2b7e4c18","walletId":"01a1f3e0-5a2c-7d41-8b6e-3c9f0a7d2e55","amount":15000000,"currency":"IDR"}}'
  echo "$key|"'{"eventId":"01a235d2-b14b-7b19-8d3a-c47e02f9165b","eventType":"TransferCompleted","schemaVersion":1,"occurredAt":"2026-12-02T08:15:30.098Z","walletId":"01a1f3e0-5a2c-7d41-8b6e-3c9f0a7d2e55","payload":{"transferId":"01a235d2-b132-7a64-b0c7-2e8f41d9a6c3","fromWalletId":"01a1f3e0-5a2c-7d41-8b6e-3c9f0a7d2e55","toWalletId":"01a20b7c-93d1-7e08-9f24-58a1c6e0b3d7","amount":12500000,"currency":"IDR"}}'
} | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
      --bootstrap-server kafka:9092 --topic wallet.transfers \
      --reader-property parse.key=true --reader-property key.separator='|'
curl -s localhost:8081/api/v1/alerts
```

Only port 8081 is published, on 127.0.0.1. For a database shell:
`docker compose exec postgres psql -U walletrisk walletrisk`.

### End-to-end stack

`compose.e2e.yaml` is an overlay that adds wallet-ledger-api, built from its Git repository at the
pinned commit `d91510e`, and its own PostgreSQL. It runs as a separate Compose project
(`wallet-risk-service-e2e`), so `down -v` there never removes the dev stack's volumes. Both stacks
publish port 8081, so run one at a time.

```bash
# Without a .env, this writes one with every secret filled in (prints no value):
bash .devcontainer/create-env.sh
# Or fill the LEDGER_* values in your own .env (see .env.example).

export COMPOSE_FILE=compose.yaml:compose.e2e.yaml
docker compose up --build --wait     # ledger on 127.0.0.1:8080, this service on 127.0.0.1:8081
bash scripts/e2e.sh                  # 44 checks, a few seconds
bash scripts/crash.sh                # 26 checks, about 5 minutes
docker compose down -v
```

- **`scripts/e2e.sh`** (bash and curl) registers users and opens wallets through the ledger, then
  triggers each rule with real API calls, with an `Idempotency-Key` on every money request: a
  large transfer, a top-up drained within the window, and 7 fast transfers (exactly one VELOCITY
  alert). It polls the alerts API until the alerts appear, checks that none is duplicated, that
  replaying a top-up and a transfer with their keys creates no event or alert, and that `/metrics`
  counts the events.
- **`scripts/crash.sh`** (bash, curl and docker compose) runs a seeded plan of 500 top-ups and
  transfers twice, clean and while killing the service 3 times, then checks the counts described
  in [Guarantees](#guarantees-and-how-each-is-tested). Its database queries are read-only. It
  prints its seed; `CRASH_SEED=<seed>` replays the same traffic.

Both stop at the first unexpected result, print the response, and exit 1. Neither prints a
secret. CI runs both on every push, each in its own job on a fresh stack.

## Configuration

The service reads environment variables only. `compose.yaml` passes them through from `.env`;
[`.env.example`](.env.example) lists every variable. A blank value counts as unset. Startup fails
on a missing or invalid value, and the error never contains a secret.

| Variable | Default | Notes |
|---|---|---|
| `POSTGRES_PASSWORD` | required | Password of the owner role; only migrations use it |
| `POSTGRES_APP_PASSWORD` | required | Password of the role the service connects as; must differ from `POSTGRES_PASSWORD` |
| `POSTGRES_DB` | `walletrisk` | |
| `POSTGRES_USER` | `walletrisk` | The owner role |
| `POSTGRES_APP_USER` | `walletrisk_app` | Must differ from `POSTGRES_USER` |
| `POSTGRES_HOST`, `POSTGRES_PORT` | `localhost`, `5432` | Compose sets `postgres` |
| `KAFKA_BROKERS` | `localhost:9092` | Comma-separated `host:port` list; compose sets `kafka:9092` |
| `HTTP_PORT` | `8081` | The container port; `APP_PORT` (default 8081) is the host port in compose |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn` or `error` |
| `RULE_LARGE_TRANSFER_MIN_AMOUNT` | `10000000` | Whole rupiah, at least 1 |
| `RULE_VELOCITY_MIN_TRANSFERS` | `5` | From 2 to 50 |
| `RULE_VELOCITY_WINDOW` | `10m` | Go duration, from 1s to 24h |
| `RULE_TOPUP_DRAIN_PERCENT` | `80` | From 1 to 100 |
| `RULE_TOPUP_DRAIN_WINDOW` | `15m` | Go duration, from 1s to 24h |
| `ACTIVITY_RETENTION` | `24h` | How long `wallet_activity` rows are kept (pruned at startup and then hourly); from 1m to 90 days, and at least the longest rule window |

The end-to-end stack adds the ledger's variables, all prefixed `LEDGER_` so they can't collide with
the ones above: `LEDGER_POSTGRES_PASSWORD`, `LEDGER_POSTGRES_APP_PASSWORD` and
`LEDGER_ADMIN_PASSWORD` (required), `LEDGER_JWT_PRIVATE_KEY` (optional; blank means a temporary
key), `LEDGER_ADMIN_EMAIL` and `LEDGER_PORT` (default 8080).

## Testing

```bash
make test     # go test -race ./...  (needs Docker: Testcontainers starts PostgreSQL and Kafka)
make lint     # golangci-lint v2.15.0
make vuln     # govulncheck
```

57 tests with 280 subtests, all passing with `-race` in about 35 s on a 16-thread machine.
Integration tests run against `postgres:18.7-alpine` and `apache/kafka:4.4.0`, the same tags as
`compose.yaml`, which the tests read from that file.

| Package | Tests (subtests) | What they cover |
|---|---|---|
| `event` | 5 (73) | Decoding and validating the contract; invalid values never quoted in errors |
| `rules` | 6 (35) | Each rule at and just below its threshold, at both window edges, out of order, bursts; deterministic results |
| `store` | 10 (70) | Migrations, the app role's privileges, append-only triggers, UUIDv7 ids, pruning, error classes |
| `consumer` | 16 | Dedup, offset commits, poison messages, retries and the DLQ, shutdown, the two crash points, alerts through Kafka, metrics |
| `api` | 7 (47) | Filters, limits, every 400 and 404, keyset pagination through PostgreSQL |
| `httpserver` | 5 (27) | Health endpoints, request ids, problem responses, route labels |
| `config` | 4 (28) | Defaults, bounds, failures without secrets |
| `metrics` | 1 | Every metric served, with the runtime collectors |
| `app` | 3 | The whole service: serving and shutdown, a port conflict, the PostgreSQL outage |

Several tests have been shown to fail when the bug they guard against is put back in, as listed in
[`docs/PLAN.md`](docs/PLAN.md), Section 6. Some examples:
- Committing the offset before the DB commit loses an event.
- Sending infrastructure errors to the DLQ puts 20 records in it.
- A `<=` in the cursor comparison returns 79 ids for 60 rows.

CI (GitHub Actions, every Action pinned by commit SHA) runs these jobs:
- `gofmt`, `go vet`, golangci-lint, `go test -race`, govulncheck
- a scan for private keys
- the Docker build
- the `e2e` job and the `crash` job, each on a fresh stack with throwaway credentials generated in the job

## Design decisions

The reasons are in [`docs/PLAN.md`](docs/PLAN.md), Section 4; the pinned versions, each checked
against its registry, are in Section 2.

| Decision | In short |
|---|---|
| Producer side | A transactional outbox in wallet-ledger-api, one publisher, key = source wallet |
| Consumer idempotency | `processed_events` row in the same transaction as the event's effects |
| Offset commits | Auto-commit off; commit only after the DB commit or the DLQ acknowledgement |
| Failure classes | Poison → DLQ at once; infrastructure → retried indefinitely, never DLQ; processing → DLQ after 5 attempts |
| Infrastructure errors | Exponential backoff with full jitter (100 ms base, 30 s cap); only the failing partition pauses; `/readyz` 503 meanwhile |
| Rules as pure functions | No I/O, clock or randomness; all time comes from `occurredAt`; integer arithmetic |
| Rule history | `wallet_activity` loaded on both sides of the event (± the longest window), so late events land in the right window |
| Database roles | Owner for migrations, least-privilege app role, append-only triggers |
| Crash-point tests | Store and committer are interfaces wrapped in tests; no test hooks in the service |
| Alerts API | Read-only, keyset pagination by `(occurred_at, id)`, RFC 9457 errors |
| Metrics | `wallet_risk_` prefix; no label takes an unbounded value |
| End-to-end stack | A Compose overlay, not a profile, so `docker compose up` stays the dev stack |

Stack: Go 1.27.4, franz-go v1.22.4, pgx v5.13.0, goose v3.30.2, `prometheus/client_golang` v1.25.0,
PostgreSQL 18.7, Apache Kafka 4.4.0 (one KRaft node). Standard library for HTTP routing and
`log/slog` JSON logs.

## Limitations and out of scope

- **No authentication on the alerts API.** It is for local or internal use; alerts hold ids,
  amounts and times only. Don't expose port 8081 to the internet.
- **No hosted instance.** Everything runs locally with Docker Compose or in a Codespace.
- One Kafka broker with replication factor 1, and one instance of the service in the stacks that
  are tested. The consumer group supports more members; the tests start them one after another.
- After a SIGKILL, the dead member stays in the consumer group until its session times out (about
  45 s), so a restarted instance waits that long before it consumes again.
- Out of scope: Schema Registry or Avro/Protobuf, Kafka transactions, an alert workflow
  (acknowledge, assign, resolve), actions back on the ledger, user-configurable or ML rules, event
  types beyond `TransferCompleted` and `TopUpCompleted`, dashboards, multiple currencies. The list
  is in [`docs/PLAN.md`](docs/PLAN.md), Section 7.
