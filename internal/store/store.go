// Package store owns the service's PostgreSQL database: migrations, the app role and the
// connection pool.
package store

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"

	"github.com/fatah-illah/wallet-risk-service/internal/config"
)

//go:embed migrations/*.sql
var migrations embed.FS

// appRoleSetting is the session setting through which migrations learn the app role's name.
const appRoleSetting = "wallet_risk.app_role"

// Open prepares the database and returns a pool connected as the app role:
//  1. as the owner, applies pending migrations (under an advisory lock, so concurrent
//     instances migrate one at a time);
//  2. as the owner, sets the app role's LOGIN and password from the configuration;
//  3. opens the pool as the app role and pings it.
//
// The owner connection is closed before Open returns; the service runs as the app role only.
func Open(ctx context.Context, pg config.Postgres, log *slog.Logger) (*pgxpool.Pool, error) {
	if err := prepare(ctx, pg, log); err != nil {
		return nil, err
	}

	poolCfg, err := pgxpool.ParseConfig(pg.AppDSN().Reveal())
	if err != nil {
		// The parse error could quote the DSN, so it is not passed on.
		return nil, errors.New("parse app database settings")
	}
	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return nil, fmt.Errorf("open app pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("connect as app role %s: %w", pg.AppUser, err)
	}
	return pool, nil
}

// prepare runs the owner's part of Open: migrations, then the app role's password.
func prepare(ctx context.Context, pg config.Postgres, log *slog.Logger) error {
	db, err := openOwner(pg)
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()

	if err := migrate(ctx, db, log); err != nil {
		return err
	}
	return setAppRolePassword(ctx, db, pg.AppUser, pg.AppPassword)
}

// openOwner returns a database/sql handle (what goose needs) for the owner role, with the app
// role's name set as a session setting for the migrations.
func openOwner(pg config.Postgres) (*sql.DB, error) {
	connCfg, err := pgx.ParseConfig(pg.OwnerDSN().Reveal())
	if err != nil {
		// The parse error could quote the DSN, so it is not passed on.
		return nil, errors.New("parse owner database settings")
	}
	connCfg.RuntimeParams[appRoleSetting] = pg.AppUser
	return stdlib.OpenDB(*connCfg), nil
}

func migrate(ctx context.Context, db *sql.DB, log *slog.Logger) error {
	locker, err := lock.NewPostgresSessionLocker()
	if err != nil {
		return fmt.Errorf("migration lock: %w", err)
	}
	files, err := fs.Sub(migrations, "migrations")
	if err != nil {
		return fmt.Errorf("load migrations: %w", err)
	}
	provider, err := goose.NewProvider(goose.DialectPostgres, db, files,
		goose.WithSessionLocker(locker))
	if err != nil {
		return fmt.Errorf("load migrations: %w", err)
	}
	results, err := provider.Up(ctx)
	if err != nil {
		return fmt.Errorf("apply migrations: %w", err)
	}
	for _, r := range results {
		log.Info("migration applied", "version", r.Source.Version, "file", r.Source.Path,
			"duration", r.Duration.String())
	}
	version, err := provider.GetDBVersion(ctx)
	if err != nil {
		return fmt.Errorf("read schema version: %w", err)
	}
	log.Info("database schema up to date", "version", version, "applied", len(results))
	return nil
}

// setAppRolePassword gives the app role LOGIN and the password from the environment. It runs at
// every startup, so a changed password takes effect on the next start. It refuses a blank
// password, the owner itself, and a role with powers beyond table privileges.
//
// Errors carry the role name and SQLSTATE only: the statement contains the password.
func setAppRolePassword(ctx context.Context, db *sql.DB, role string, password config.Secret) error {
	if password.Reveal() == "" {
		return fmt.Errorf("app role %s: password is blank", role)
	}

	var isOwner, exists, privileged bool
	err := db.QueryRowContext(ctx, `
		SELECT $1 = current_user,
		       r.rolname IS NOT NULL,
		       coalesce(r.rolsuper OR r.rolcreaterole OR r.rolcreatedb OR r.rolreplication OR r.rolbypassrls, false)
		FROM (SELECT 1) AS one
		LEFT JOIN pg_roles r ON r.rolname = $1`, role).Scan(&isOwner, &exists, &privileged)
	if err != nil {
		return fmt.Errorf("app role %s: look up role: %w", role, err)
	}
	switch {
	case isOwner:
		return fmt.Errorf("app role %s: must not be the owner role", role)
	case !exists:
		return fmt.Errorf("app role %s: role does not exist", role)
	case privileged:
		return fmt.Errorf("app role %s: has SUPERUSER, CREATEROLE, CREATEDB, REPLICATION or BYPASSRLS", role)
	}

	// ALTER ROLE takes no bind parameters, so PostgreSQL itself quotes the name (%I) and the
	// password (%L) from bind values: no string concatenation in Go, no injection.
	var stmt string
	if err := db.QueryRowContext(ctx, `SELECT format('ALTER ROLE %I WITH LOGIN PASSWORD %L', $1::text, $2::text)`,
		role, password.Reveal()).Scan(&stmt); err != nil {
		return fmt.Errorf("app role %s: build statement: %s", role, sqlState(err))
	}
	if _, err := db.ExecContext(ctx, stmt); err != nil {
		return fmt.Errorf("app role %s: set password: %s", role, sqlState(err))
	}
	return nil
}

// sqlState describes err without its message, which could quote the statement.
func sqlState(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return "SQLSTATE " + pgErr.Code
	}
	return "no SQLSTATE (connection or context error)"
}
