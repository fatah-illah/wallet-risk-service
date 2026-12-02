-- The consumer's tables (docs/PLAN.md, Section 4). All times are timestamptz (stored as UTC);
-- amounts are whole rupiah as bigint.

-- +goose Up

-- One row per event the consumer has handled, written in the same transaction as the event's
-- effects. The primary key makes a redelivered event a no-op.
CREATE TABLE processed_events (
    event_id     uuid        PRIMARY KEY,
    -- Unknown event types are recorded too (events.md, Section 4), so no list of values here.
    event_type   text        NOT NULL CHECK (length(event_type) BETWEEN 1 AND 100),
    processed_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE alerts (
    id          uuid        PRIMARY KEY DEFAULT uuidv7() CHECK (uuid_extract_version(id) = 7),
    rule        text        NOT NULL CHECK (rule IN ('LARGE_TRANSFER', 'VELOCITY', 'TOPUP_THEN_DRAIN')),
    wallet_id   uuid        NOT NULL,
    event_id    uuid        NOT NULL REFERENCES processed_events (event_id),
    amount      bigint      NOT NULL CHECK (amount > 0),
    -- Ids and numbers only, never text that could hold personal data: an object whose values,
    -- at any depth, are numbers, UUID strings, arrays or objects.
    details     jsonb       NOT NULL DEFAULT '{}' CHECK (
        jsonb_typeof(details) = 'object'
        AND octet_length(details::text) <= 4096
        AND NOT jsonb_path_exists(details,
            'strict $.** ? (@.type() == "boolean" || @.type() == "null"
                || (@.type() == "string"
                    && !(@ like_regex "^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")))')
    ),
    occurred_at timestamptz NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),
    -- A redelivered event can never create a second alert for the same rule.
    CONSTRAINT alerts_rule_event_id_key UNIQUE (rule, event_id)
);

-- Keyset pagination of the alerts API, newest first on (created_at, id): one index for the
-- walletId filter, one for the unfiltered list.
CREATE INDEX alerts_wallet_id_created_at_id_idx ON alerts (wallet_id, created_at DESC, id DESC);
CREATE INDEX alerts_created_at_id_idx ON alerts (created_at DESC, id DESC);

-- Rule history: a wallet's top-ups and outgoing transfers, by event time.
CREATE TABLE wallet_activity (
    event_id    uuid        PRIMARY KEY REFERENCES processed_events (event_id),
    wallet_id   uuid        NOT NULL,
    kind        text        NOT NULL CHECK (kind IN ('TOPUP', 'TRANSFER_OUT')),
    amount      bigint      NOT NULL CHECK (amount > 0),
    occurred_at timestamptz NOT NULL
);

-- "This wallet's rows in a time window", for the rules.
CREATE INDEX wallet_activity_wallet_id_occurred_at_idx ON wallet_activity (wallet_id, occurred_at);
-- The pruning job deletes rows older than 24 h by occurred_at.
CREATE INDEX wallet_activity_occurred_at_idx ON wallet_activity (occurred_at);

-- processed_events and alerts are append-only. The app role has no UPDATE or DELETE privilege on
-- them; these triggers also stop the owner (and anyone else who is not a superuser skipping
-- triggers) from changing or removing rows.
-- +goose StatementBegin
CREATE FUNCTION reject_change() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    RAISE EXCEPTION '% is append-only: % is not allowed', TG_TABLE_NAME, TG_OP
        USING ERRCODE = 'restrict_violation';
END
$$;
-- +goose StatementEnd

CREATE TRIGGER processed_events_append_only BEFORE UPDATE OR DELETE ON processed_events
    FOR EACH ROW EXECUTE FUNCTION reject_change();
CREATE TRIGGER processed_events_no_truncate BEFORE TRUNCATE ON processed_events
    FOR EACH STATEMENT EXECUTE FUNCTION reject_change();
CREATE TRIGGER alerts_append_only BEFORE UPDATE OR DELETE ON alerts
    FOR EACH ROW EXECUTE FUNCTION reject_change();
CREATE TRIGGER alerts_no_truncate BEFORE TRUNCATE ON alerts
    FOR EACH STATEMENT EXECUTE FUNCTION reject_change();

-- +goose StatementBegin
DO $$
DECLARE
    v_role text := current_setting('wallet_risk.app_role');
BEGIN
    EXECUTE format('GRANT SELECT, INSERT ON processed_events, alerts TO %I', v_role);
    -- DELETE only for the pruning job.
    EXECUTE format('GRANT SELECT, INSERT, DELETE ON wallet_activity TO %I', v_role);
END
$$;
-- +goose StatementEnd
