# Alerts API

A read-only HTTP API over the alerts the risk rules raise. Served on port **8081**
(`http://localhost:8081` with `docker compose up`).

> **No authentication.** The API is meant for local or internal use only (see
> [`PLAN.md`](PLAN.md), "Out of scope"). Alerts hold ids, amounts and times only, never personal
> data. Do not expose port 8081 to the internet.

| Endpoint | Purpose |
|---|---|
| `GET /api/v1/alerts` | List alerts, newest first, one page at a time |
| `GET /api/v1/alerts/{id}` | One alert by id |

The examples below are real responses after publishing the two example events of
[`events.md`](events.md): a 15,000,000 top-up, then a 12,500,000 transfer from the same wallet,
which raises a `LARGE_TRANSFER` and a `TOPUP_THEN_DRAIN` alert.

## The alert object

Fields are the columns of the `alerts` table, in camelCase.

| Field | Type | Meaning |
|---|---|---|
| `id` | string, UUIDv7 | The alert's id |
| `rule` | string | `LARGE_TRANSFER`, `VELOCITY` or `TOPUP_THEN_DRAIN` |
| `walletId` | string, UUID | The wallet the alert is about |
| `eventId` | string, UUID | The event that raised it |
| `amount` | integer | The raising event's amount, whole rupiah |
| `details` | object | Rule-specific ids and numbers, exactly as stored (see [`PLAN.md`](PLAN.md), "v1 rules") |
| `occurredAt` | string, RFC 3339 UTC | The raising event's `occurredAt` (event time) |
| `createdAt` | string, RFC 3339 UTC | When the alert was inserted |

## `GET /api/v1/alerts`

| Query parameter | Default | Rule |
|---|---|---|
| `walletId` | all wallets | A UUID |
| `rule` | all rules | `LARGE_TRANSFER`, `VELOCITY` or `TOPUP_THEN_DRAIN` |
| `from` | none | RFC 3339 (`2026-12-02T08:00:00Z`; URL-encode a `+` offset as `%2B`). **Inclusive:** `occurredAt >= from` |
| `to` | none | RFC 3339. **Exclusive:** `occurredAt < to`. Must be after `from` |
| `limit` | 20 | Items per page, 1–100 |
| `cursor` | first page | The `nextCursor` of the previous page |

Each parameter may be given once; unknown parameters are ignored.

**Order and pagination.** Alerts come newest first by `(occurredAt, id)`: `id` breaks ties between
alerts with the same `occurredAt`, so the order is total and pages never overlap or skip an alert.
`nextCursor` is an opaque string that marks the position after the last item; it is `null` on the
last page. To get the next page, send it back as `cursor` **with the same filters**: the cursor
only marks a position, and the filters always come from the request.

```
GET /api/v1/alerts?limit=1
```

```json
{
  "items": [
    {
      "id": "01a236b4-86be-7ba3-99b1-cf6f842a1925",
      "rule": "TOPUP_THEN_DRAIN",
      "walletId": "01a1f3e0-5a2c-7d41-8b6e-3c9f0a7d2e55",
      "eventId": "01a235d2-b14b-7b19-8d3a-c47e02f9165b",
      "amount": 12500000,
      "details": {
        "percent": 80,
        "topUpAmount": 15000000,
        "topUpEventId": "01a235cd-b12b-7f02-a4d8-91e6c3b05a7f",
        "drainedAmount": 12500000,
        "transferCount": 1,
        "windowSeconds": 900,
        "transferEventIds": ["01a235d2-b14b-7b19-8d3a-c47e02f9165b"]
      },
      "occurredAt": "2026-12-02T08:15:30.098Z",
      "createdAt": "2026-12-02T12:22:10.364232Z"
    }
  ],
  "nextCursor": "djE6MTc5NjE5OTMzMDA5ODAwMDowMWEyMzZiNC04NmJlLTdiYTMtOTliMS1jZjZmODQyYTE5MjU"
}
```

```
GET /api/v1/alerts?limit=1&cursor=djE6MTc5NjE5OTMzMDA5ODAwMDowMWEyMzZiNC04NmJlLTdiYTMtOTliMS1jZjZmODQyYTE5MjU
```

```json
{
  "items": [
    {
      "id": "01a236b4-86be-70d9-ae9f-bca6644c5ebc",
      "rule": "LARGE_TRANSFER",
      "walletId": "01a1f3e0-5a2c-7d41-8b6e-3c9f0a7d2e55",
      "eventId": "01a235d2-b14b-7b19-8d3a-c47e02f9165b",
      "amount": 12500000,
      "details": {
        "minAmount": 10000000,
        "toWalletId": "01a20b7c-93d1-7e08-9f24-58a1c6e0b3d7",
        "transferId": "01a235d2-b132-7a64-b0c7-2e8f41d9a6c3",
        "transferAmount": 12500000
      },
      "occurredAt": "2026-12-02T08:15:30.098Z",
      "createdAt": "2026-12-02T12:22:10.364232Z"
    }
  ],
  "nextCursor": null
}
```

Both alerts have the same `occurredAt`; the second page follows from the id order.

Filters combine:

```
GET /api/v1/alerts?walletId=01a1f3e0-5a2c-7d41-8b6e-3c9f0a7d2e55&rule=LARGE_TRANSFER&from=2026-12-02T08:00:00Z&to=2026-12-02T09:00:00Z
```

## `GET /api/v1/alerts/{id}`

Returns one alert object, as in the list. An id that is unknown, or is not a UUID, is a `404`.

```
GET /api/v1/alerts/01a236b4-86be-70d9-ae9f-bca6644c5ebc
```

## Errors

Errors are [RFC 9457](https://www.rfc-editor.org/rfc/rfc9457) problem details,
`Content-Type: application/problem+json`, with two extra fields: a stable `code` to branch on and
the `requestId`, which is also the `X-Request-Id` response header (send your own `X-Request-Id`,
`[A-Za-z0-9._-]{1,64}`, to choose it). Error responses never repeat the request's values or
internal error text.

| Status | `code` | When |
|---|---|---|
| 400 | `VALIDATION_FAILED` | A query parameter is invalid; each one is listed in `errors` by name |
| 400 | `MALFORMED_REQUEST` | The `cursor` was not produced by this API (tampered or truncated) |
| 404 | `RESOURCE_NOT_FOUND` | No alert has the id, the id is not a UUID, or the path does not exist |
| 405 | `METHOD_NOT_ALLOWED` | Any method but `GET` or `HEAD`; the `Allow` header lists them |
| 500 | `INTERNAL_ERROR` | An unexpected error; the details are only in the service log, under the `requestId` |

```
GET /api/v1/alerts?limit=500&rule=evil<script>&walletId=x
```

```json
{
  "type": "about:blank",
  "title": "Validation failed",
  "status": 400,
  "detail": "One or more query parameters are invalid",
  "code": "VALIDATION_FAILED",
  "requestId": "AGBFPKW5SYVXTP4S5LW43RHBEE",
  "errors": [
    {"field": "limit", "message": "must be an integer from 1 to 100"},
    {"field": "rule", "message": "must be one of LARGE_TRANSFER, VELOCITY, TOPUP_THEN_DRAIN"},
    {"field": "walletId", "message": "must be a UUID"}
  ]
}
```

```json
{
  "type": "about:blank",
  "title": "Malformed request",
  "status": 400,
  "detail": "Invalid cursor",
  "code": "MALFORMED_REQUEST",
  "requestId": "XEBPZDLVW6FKK34BHFLNBBGNNI"
}
```

```json
{
  "type": "about:blank",
  "title": "Resource not found",
  "status": 404,
  "detail": "Alert not found",
  "code": "RESOURCE_NOT_FOUND",
  "requestId": "6MDBDO3KVVVBTO6UXYQELXQRKA"
}
```

## Operational endpoints

Also on port 8081, also without authentication:

| Endpoint | Purpose |
|---|---|
| `GET /healthz` | Liveness: `200 {"status":"ok"}` while the process runs |
| `GET /readyz` | Readiness: `200 {"status":"ready"}`, or `503` with the failing checks (`postgres`, `kafka`, `consumer`) |
| `GET /metrics` | Prometheus metrics, listed in [`PLAN.md`](PLAN.md), "Metrics" |
