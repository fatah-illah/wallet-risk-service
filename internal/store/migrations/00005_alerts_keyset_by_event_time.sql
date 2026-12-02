-- The alerts API lists alerts newest first by event time, keyset-paginated on (occurred_at, id),
-- optionally for one wallet. These two indexes serve that order directly. They replace the
-- (created_at, id) indexes of 00003, which no query uses, and the (wallet_id, occurred_at) index
-- of 00004: its lookup (a wallet's alerts in an event-time range) uses the new wallet index.

-- +goose Up
DROP INDEX alerts_wallet_id_created_at_id_idx;
DROP INDEX alerts_created_at_id_idx;
DROP INDEX alerts_wallet_id_occurred_at_idx;
CREATE INDEX alerts_occurred_at_id_idx ON alerts (occurred_at DESC, id DESC);
CREATE INDEX alerts_wallet_id_occurred_at_id_idx ON alerts (wallet_id, occurred_at DESC, id DESC);
