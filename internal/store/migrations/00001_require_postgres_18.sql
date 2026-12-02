-- The schema relies on PostgreSQL 18 features (uuidv7(), uuid_extract_version()).
-- Fail early on an older server instead of later with an obscure error.

-- +goose Up
-- +goose StatementBegin
DO $$
BEGIN
    IF current_setting('server_version_num')::int < 180000 THEN
        RAISE EXCEPTION 'PostgreSQL 18 or newer is required, found %', version();
    END IF;
END
$$;
-- +goose StatementEnd
