-- Least-privilege database role for the running service.
--
-- Migrations run as the database OWNER (POSTGRES_USER). The service connects as a separate role
-- (POSTGRES_APP_USER), whose name the migration runner passes in as the session setting
-- wallet_risk.app_role. That role:
--   * owns nothing, so it cannot ALTER, DROP or disable triggers on any table;
--   * is not a superuser, so it cannot skip triggers with session_replication_role;
--   * gets only the table privileges each migration grants it.
-- It is created NOLOGIN, without a password. Secrets never live in migrations: at every startup,
-- after migrating, the service sets LOGIN and the password from the environment.
--
-- Every later migration that adds a table must GRANT the app role only what it needs on it.

-- +goose Up
-- +goose StatementBegin
DO $$
DECLARE
    v_role text := current_setting('wallet_risk.app_role', true);
BEGIN
    IF v_role IS NULL OR v_role !~ '^[a-z_][a-z0-9_]{0,62}$' THEN
        RAISE EXCEPTION 'session setting wallet_risk.app_role must be a role name matching [a-z_][a-z0-9_]{0,62}';
    END IF;
    IF v_role = current_user THEN
        RAISE EXCEPTION 'the app role must not be the owner role that runs migrations';
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = v_role) THEN
        EXECUTE format(
            'CREATE ROLE %I NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOREPLICATION NOBYPASSRLS',
            v_role);
    END IF;

    -- Only the owner and the app role may connect; nobody else may create temporary tables.
    EXECUTE format('REVOKE ALL ON DATABASE %I FROM PUBLIC', current_database());
    EXECUTE format('GRANT CONNECT ON DATABASE %I TO %I', current_database(), v_role);

    -- The schema is usable by the app role only, and only the owner may create objects in it.
    REVOKE ALL ON SCHEMA public FROM PUBLIC;
    EXECUTE format('GRANT USAGE ON SCHEMA public TO %I', v_role);

    -- Every session, including psql, sees timestamps in UTC.
    EXECUTE format('ALTER DATABASE %I SET timezone TO %L', current_database(), 'UTC');
END
$$;
-- +goose StatementEnd
