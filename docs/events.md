# Wallet events: contract v1

The events that wallet-ledger-api publishes and wallet-risk-service consumes. This file is the
contract. Both sides follow it, and a change to it follows the rules in
[Compatibility](#compatibility).

---

## 1. Transport

| Item | Value |
|---|---|
| Producer | wallet-ledger-api, through a transactional outbox (an outbox row is written in the same DB transaction as the posting; a publisher sends it to Kafka) |
| Topic | `wallet.transfers` |
| Key | The **source wallet id** (UUID string): `fromWalletId` for a transfer, the topped-up wallet for a top-up |
| Value | UTF-8 JSON, one event per message |
| Delivery | **At least once.** An event can arrive more than once (publisher retry, consumer restart). Consumers dedupe by `eventId`. |
| Ordering | Kafka keeps order per key. A wallet's top-ups and outgoing transfers share its key, so they arrive in the order the outbox published them. Incoming transfers are keyed by the **sender**, so they are not ordered with the recipient's own events. |
| Headers | None required. Consumers must not depend on Kafka headers for v1. |
| Schema registry | None. This document is the schema. |

### No personal data
Events carry **ids, amounts and times only**. They never contain names, emails, wallet numbers,
transfer notes or any other user-entered text. A new field that would add personal data is not
allowed in any version.

## 2. Envelope

Every event has the same top-level fields. Event-specific data sits in `payload`. All names are
camelCase.

| Field | Type | Meaning |
|---|---|---|
| `eventId` | string, UUIDv7 | Unique id of this event. **The dedup key**: two messages with the same `eventId` are the same event. |
| `eventType` | string | `"TransferCompleted"` or `"TopUpCompleted"` |
| `schemaVersion` | integer | `1` for this contract |
| `occurredAt` | string, ISO-8601 UTC | When the money moved (see below) |
| `walletId` | string, UUID | The source wallet. Always equal to the Kafka key. |
| `payload` | object | Event-specific fields (Section 3) |

### `occurredAt`
- Format: RFC 3339 in UTC with a `Z` suffix.
  - **Producers send millisecond precision**, e.g. `2026-12-02T08:15:30.123Z`.
  - **Consumers accept 0 to 9 fractional digits**, because common serializers (such as Java's
    `Instant`) drop a zero fraction (`2026-12-02T08:15:30Z`) or write 6 or 9 digits. Any offset
    other than `Z` (such as `+07:00` or `+00:00`) and anything unparseable is a poison message.
  - wallet-risk-service stores the value at microsecond precision (PostgreSQL `timestamptz`),
    truncating any further digits.
- Value: the `created_at` of the ledger's journal row for the posting. The ledger sets it with
  PostgreSQL `now()`, which is the **start time of the posting transaction, not its commit time**.
- So **`occurredAt` is not commit order.** A transaction that started earlier can commit, and be
  published, after one that started later. Events can therefore arrive slightly out of
  `occurredAt` order, even within one key. Transactions are short, so the skew is normally
  milliseconds.
- Consumers use `occurredAt` as the **event time** (for example, for time windows) and must
  tolerate this skew. They must not assume it only increases.

### `amount`
- A JSON **integer** in **whole rupiah**, ≥ 1. Never a decimal, a string or an exponent form.
- Consumers read it as a 64-bit signed integer. The ledger currently caps a single top-up or
  transfer at 50,000,000 IDR, far inside the range JSON numbers hold exactly (2⁵³).

## 3. Events

### TransferCompleted
Published when a transfer between two wallets is posted.

| Payload field | Type | Meaning |
|---|---|---|
| `transferId` | string, UUID | The ledger's transfer id (`transfers.id`, same as the journal id) |
| `fromWalletId` | string, UUID | Source wallet. Equals the envelope `walletId` and the Kafka key. |
| `toWalletId` | string, UUID | Destination wallet |
| `amount` | integer | Whole rupiah, ≥ 1 |
| `currency` | string | Always `"IDR"` |

```json
{
  "eventId": "01a235d2-b14b-7b19-8d3a-c47e02f9165b",
  "eventType": "TransferCompleted",
  "schemaVersion": 1,
  "occurredAt": "2026-12-02T08:15:30.098Z",
  "walletId": "01a1f3e0-5a2c-7d41-8b6e-3c9f0a7d2e55",
  "payload": {
    "transferId": "01a235d2-b132-7a64-b0c7-2e8f41d9a6c3",
    "fromWalletId": "01a1f3e0-5a2c-7d41-8b6e-3c9f0a7d2e55",
    "toWalletId": "01a20b7c-93d1-7e08-9f24-58a1c6e0b3d7",
    "amount": 12500000,
    "currency": "IDR"
  }
}
```
Kafka key: `01a1f3e0-5a2c-7d41-8b6e-3c9f0a7d2e55`

### TopUpCompleted
Published when a top-up into a wallet is posted.

| Payload field | Type | Meaning |
|---|---|---|
| `topUpId` | string, UUID | The top-up's journal id (the ledger has no separate top-up table) |
| `walletId` | string, UUID | The topped-up wallet. Equals the envelope `walletId` and the Kafka key. |
| `amount` | integer | Whole rupiah, ≥ 1 |
| `currency` | string | Always `"IDR"` |

```json
{
  "eventId": "01a235cd-b12b-7f02-a4d8-91e6c3b05a7f",
  "eventType": "TopUpCompleted",
  "schemaVersion": 1,
  "occurredAt": "2026-12-02T08:10:02.395Z",
  "walletId": "01a1f3e0-5a2c-7d41-8b6e-3c9f0a7d2e55",
  "payload": {
    "topUpId": "01a235cd-b11b-7c3e-9a51-6f0d2b7e4c18",
    "walletId": "01a1f3e0-5a2c-7d41-8b6e-3c9f0a7d2e55",
    "amount": 15000000,
    "currency": "IDR"
  }
}
```
Kafka key: `01a1f3e0-5a2c-7d41-8b6e-3c9f0a7d2e55`

## 4. How consumers handle messages

| Message | Handling |
|---|---|
| Valid v1 event of a known type | Processed. Its `eventId` is recorded so a redelivery is skipped. |
| Same `eventId` seen again | Skipped (no new effects), offset committed. |
| Unknown `eventType`, supported `schemaVersion` | Recorded as processed and skipped, and counted in a metric. New event types can then be added without breaking consumers. |
| Invalid JSON, a missing or wrongly typed required field, or an unsupported `schemaVersion` | A **poison message**: sent straight to the dead-letter topic `wallet.transfers.dlq`, without retries. |

Unknown fields, in the envelope or in `payload`, are **ignored**, never rejected.

## 5. Compatibility

- **Within v1 (no version change):** only **optional** fields may be added, to the envelope or
  to a payload. Consumers ignore fields they don't know, so older consumers keep working.
- **Breaking changes** need `schemaVersion: 2`: removing a field, renaming it, changing its
  type, format or meaning, making an optional field required, or changing what the Kafka key is.
  v2 events go to the same topic. The producer starts publishing v2 only after every consumer
  supports it, and stops publishing v1 only after that.
- **New event types** can be added at any time without a version bump. Older consumers skip
  them (Section 4).
- **`eventId` keeps its meaning forever.** It is the dedup key in every version, and a
  republished or migrated event keeps its original `eventId`.
- **Personal data is never added** (Section 1), in any version.
- Every change to this contract updates this file in the same change, with a short changelog
  line below.

## Changelog

| Version | Change |
|---|---|
| 1 | First version: `TransferCompleted`, `TopUpCompleted` |
| 1 | Clarified `occurredAt`: producers send milliseconds; consumers accept 0–9 fractional digits with a `Z` suffix. No version change: every value valid before is still valid. |
