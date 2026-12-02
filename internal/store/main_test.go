package store

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"

	"github.com/fatah-illah/wallet-risk-service/internal/config"
	"github.com/fatah-illah/wallet-risk-service/internal/testsupport"
)

// server is one PostgreSQL container shared by every test in the package. Each test gets its
// own database and app role (newDB), so tests do not see each other's rows or passwords.
var (
	server *testsupport.Postgres
	dbSeq  atomic.Int64
)

func TestMain(m *testing.M) {
	flag.Parse()
	if testing.Short() {
		fmt.Println("skipping store integration tests in -short mode")
		os.Exit(0)
	}
	var err error
	server, err = testsupport.StartPostgres(context.Background())
	if err != nil {
		fmt.Fprintln(os.Stderr, "start postgres:", err)
		os.Exit(1)
	}
	code := m.Run()
	_ = testcontainers.TerminateContainer(server.Container)
	os.Exit(code)
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(io.Discard, nil))
}

// testDB is an empty database of its own, with an owner pool on it. Nothing is migrated yet.
type testDB struct {
	cfg   config.Postgres
	owner *pgxpool.Pool
}

func newDB(t *testing.T) testDB {
	t.Helper()
	n := dbSeq.Add(1)
	name := fmt.Sprintf("t%d", n)
	cfg := config.Postgres{
		Host:          server.Host,
		Port:          server.Port,
		DB:            testsupport.OwnerUser,
		OwnerUser:     testsupport.OwnerUser,
		OwnerPassword: config.NewSecret(testsupport.OwnerPassword),
		AppUser:       name + "_app",
		AppPassword:   config.NewSecret(fmt.Sprintf("app-pw-%d", n)),
	}

	admin, err := pgx.Connect(t.Context(), cfg.OwnerDSN().Reveal())
	if err != nil {
		t.Fatalf("connect as owner: %v", err)
	}
	defer func() { _ = admin.Close(context.Background()) }()
	if _, err := admin.Exec(t.Context(), "CREATE DATABASE "+name); err != nil {
		t.Fatalf("create database: %v", err)
	}

	cfg.DB = name
	owner, err := pgxpool.New(t.Context(), cfg.OwnerDSN().Reveal())
	if err != nil {
		t.Fatalf("owner pool: %v", err)
	}
	t.Cleanup(owner.Close)
	return testDB{cfg: cfg, owner: owner}
}

// open runs the whole startup (migrations, app role password, app pool) on the test database.
func (d testDB) open(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool, err := Open(t.Context(), d.cfg, discardLogger())
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// connectAs opens a single connection as user/password and returns it, or the connect error.
func (d testDB) connectAs(t *testing.T, user, password string) (*pgx.Conn, error) {
	t.Helper()
	p := d.cfg
	p.AppUser, p.AppPassword = user, config.NewSecret(password)
	conn, err := pgx.Connect(t.Context(), p.AppDSN().Reveal())
	if err == nil {
		t.Cleanup(func() { _ = conn.Close(context.Background()) })
	}
	return conn, err
}

// sqlStateOf returns the SQLSTATE of err, "" for nil, or a marker for a non-PostgreSQL error.
func sqlStateOf(err error) string {
	if err == nil {
		return ""
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code
	}
	return "not a PostgreSQL error: " + err.Error()
}
