-- The rules load a wallet's recent alerts by event time (occurred_at), within the longest rule
-- window on both sides of the event.

-- +goose Up
CREATE INDEX alerts_wallet_id_occurred_at_idx ON alerts (wallet_id, occurred_at);
