package store

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/fatah-illah/wallet-risk-service/internal/config"
	"github.com/fatah-illah/wallet-risk-service/internal/event"
	"github.com/fatah-illah/wallet-risk-service/internal/rules"
	"github.com/fatah-illah/wallet-risk-service/internal/testsupport"
)

func TestComposePinsTheServerVersion(t *testing.T) {
	image, err := testsupport.ComposeImage("postgres")
	if err != nil {
		t.Fatal(err)
	}
	// An exact major.minor tag, never "latest" or a bare major like "18".
	m := regexp.MustCompile(`^postgres:(\d+\.\d+)-alpine$`).FindStringSubmatch(image)
	if m == nil {
		t.Fatalf("compose.yaml image %q is not postgres:<major>.<minor>-alpine", image)
	}

	var serverVersion string
	if err := newDB(t).owner.QueryRow(t.Context(), "SHOW server_version").Scan(&serverVersion); err != nil {
		t.Fatal(err)
	}
	if serverVersion != m[1] {
		t.Errorf("server_version = %q, compose.yaml pins %q", serverVersion, m[1])
	}
}

func TestComposeImageFromFailsWithoutAnImageLine(t *testing.T) {
	file := filepath.Join(t.TempDir(), "compose.yaml")
	if err := os.WriteFile(file, []byte("services: {}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := testsupport.ComposeImageFrom(file, "postgres"); err == nil || !strings.Contains(err.Error(), "postgres") {
		t.Errorf("ComposeImageFrom = %v, want an error naming postgres", err)
	}
}

func TestMigrationsApplyFromEmpty(t *testing.T) {
	db := newDB(t)
	app := db.open(t)

	var version int64
	if err := db.owner.QueryRow(t.Context(), "SELECT max(version_id) FROM goose_db_version").Scan(&version); err != nil {
		t.Fatal(err)
	}
	if version != 5 {
		t.Errorf("schema version = %d, want 5", version)
	}

	for _, table := range []string{"processed_events", "alerts", "wallet_activity"} {
		var exists bool
		if err := app.QueryRow(t.Context(), "SELECT to_regclass($1) IS NOT NULL", table).Scan(&exists); err != nil {
			t.Fatal(err)
		}
		if !exists {
			t.Errorf("table %s does not exist", table)
		}
	}

	// Every time column is timestamptz, and sessions run in UTC.
	var naive []string
	rows, err := db.owner.Query(t.Context(), `
		SELECT table_name || '.' || column_name FROM information_schema.columns
		WHERE table_schema = 'public' AND table_name <> 'goose_db_version'
		  AND data_type LIKE 'timestamp%' AND data_type <> 'timestamp with time zone'`)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var c string
		if err := rows.Scan(&c); err != nil {
			t.Fatal(err)
		}
		naive = append(naive, c)
	}
	if len(naive) > 0 {
		t.Errorf("columns without time zone: %v", naive)
	}
	var tz string
	if err := app.QueryRow(t.Context(), "SHOW timezone").Scan(&tz); err != nil {
		t.Fatal(err)
	}
	if tz != "UTC" {
		t.Errorf("app session timezone = %q, want UTC", tz)
	}

	// A second startup applies nothing and still succeeds.
	db.open(t)
}

func TestMigrationsRequireTheAppRoleSetting(t *testing.T) {
	tests := []struct {
		name    string
		appRole string
		wantErr string
	}{
		{"setting missing", "", "wallet_risk.app_role"},
		{"setting is the owner", testsupport.OwnerUser, "must not be the owner"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := newDB(t)
			// A plain owner connection, then the setting as the test case wants it.
			connCfg, err := pgx.ParseConfig(d.cfg.OwnerDSN().Reveal())
			if err != nil {
				t.Fatal(err)
			}
			if tt.appRole != "" {
				connCfg.RuntimeParams[appRoleSetting] = tt.appRole
			}
			sqlDB := stdlib.OpenDB(*connCfg)
			defer func() { _ = sqlDB.Close() }()

			err = migrate(t.Context(), sqlDB, discardLogger())
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("migrate = %v, want an error containing %q", err, tt.wantErr)
			}
		})
	}
}

func TestAppRolePassword(t *testing.T) {
	const tricky = `pa'ss"word; DROP ROLE x; -- \ $1 %L`

	t.Run("migrations alone leave the app role unable to log in", func(t *testing.T) {
		d := newDB(t)
		sqlDB, err := openOwner(d.cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = sqlDB.Close() }()
		if err := migrate(t.Context(), sqlDB, discardLogger()); err != nil {
			t.Fatal(err)
		}
		var canLogin bool
		if err := d.owner.QueryRow(t.Context(), "SELECT rolcanlogin FROM pg_roles WHERE rolname = $1", d.cfg.AppUser).Scan(&canLogin); err != nil {
			t.Fatal(err)
		}
		if canLogin {
			t.Error("app role can log in before its password is set")
		}
		if _, err := d.connectAs(t, d.cfg.AppUser, d.cfg.AppPassword.Reveal()); err == nil {
			t.Error("app role connected before its password was set")
		}
	})

	t.Run("password with quotes and SQL is set verbatim", func(t *testing.T) {
		d := newDB(t)
		d.cfg.AppPassword = config.NewSecret(tricky)
		d.open(t)

		conn, err := d.connectAs(t, d.cfg.AppUser, tricky)
		if err != nil {
			t.Fatalf("connect with the tricky password: %v", err)
		}
		var user string
		if err := conn.QueryRow(t.Context(), "SELECT current_user").Scan(&user); err != nil {
			t.Fatal(err)
		}
		if user != d.cfg.AppUser {
			t.Errorf("current_user = %q, want %q", user, d.cfg.AppUser)
		}
	})

	t.Run("a changed password takes effect at the next startup", func(t *testing.T) {
		d := newDB(t)
		d.open(t)
		old := d.cfg.AppPassword.Reveal()

		d.cfg.AppPassword = config.NewSecret("rotated-password")
		d.open(t)

		if _, err := d.connectAs(t, d.cfg.AppUser, old); sqlStateOf(err) != "28P01" {
			t.Errorf("old password: got %v, want SQLSTATE 28P01 (invalid_password)", err)
		}
		if _, err := d.connectAs(t, d.cfg.AppUser, "rotated-password"); err != nil {
			t.Errorf("new password: %v", err)
		}
	})

	refusals := []struct {
		name     string
		role     func(d testDB) string
		password string
		before   func(t *testing.T, d testDB)
		wantErr  string
	}{
		{
			name:     "blank password",
			role:     func(d testDB) string { return d.cfg.AppUser },
			password: "",
			wantErr:  "password is blank",
		},
		{
			name:     "role is the owner",
			role:     func(testDB) string { return testsupport.OwnerUser },
			password: tricky,
			wantErr:  "must not be the owner",
		},
		{
			name:     "role does not exist",
			role:     func(testDB) string { return "no_such_role" },
			password: tricky,
			wantErr:  "does not exist",
		},
		{
			name:     "role has CREATEDB",
			role:     func(d testDB) string { return d.cfg.AppUser },
			password: tricky,
			before: func(t *testing.T, d testDB) {
				if _, err := d.owner.Exec(t.Context(), "ALTER ROLE "+d.cfg.AppUser+" CREATEDB"); err != nil {
					t.Fatal(err)
				}
			},
			wantErr: "CREATEDB",
		},
	}
	for _, tt := range refusals {
		t.Run("refuses "+tt.name, func(t *testing.T) {
			d := newDB(t)
			sqlDB, err := openOwner(d.cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = sqlDB.Close() }()
			if err := migrate(t.Context(), sqlDB, discardLogger()); err != nil {
				t.Fatal(err)
			}
			if tt.before != nil {
				tt.before(t, d)
			}

			err = setAppRolePassword(t.Context(), sqlDB, tt.role(d), config.NewSecret(tt.password))
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("setAppRolePassword = %v, want an error containing %q", err, tt.wantErr)
			}
			if tt.password != "" && strings.Contains(err.Error(), tt.password) {
				t.Errorf("error contains the password: %v", err)
			}
			var canLogin bool
			if err := d.owner.QueryRow(t.Context(), "SELECT rolcanlogin FROM pg_roles WHERE rolname = $1", d.cfg.AppUser).Scan(&canLogin); err != nil {
				t.Fatal(err)
			}
			if canLogin {
				t.Error("the app role was given LOGIN although the call was refused")
			}
		})
	}
}

// The readiness check is the pool's Ping (internal/app).
func TestPingIsTheReadinessCheck(t *testing.T) {
	d := newDB(t)
	if err := d.open(t).Ping(t.Context()); err != nil {
		t.Errorf("Ping with the server up: %v", err)
	}

	down := d.cfg
	down.Host, down.Port = "127.0.0.1", 1 // nothing listens there
	pool, err := pgxpool.New(t.Context(), down.AppDSN().Reveal())
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if err := pool.Ping(t.Context()); err == nil {
		t.Error("Ping succeeded with the server unreachable")
	}

	if _, err := Open(t.Context(), down, discardLogger()); err == nil {
		t.Error("Open succeeded with the server unreachable")
	}
}

func TestPruneActivityDeletesOnlyRowsOlderThanTheRetention(t *testing.T) {
	d := newDB(t)
	events := NewEvents(d.open(t), rules.DefaultConfig())
	now := time.Now().UTC()

	old := event.Event{ID: "01a23800-0000-7000-8000-000000000001", Type: event.TypeTopUpCompleted, OccurredAt: now.Add(-25 * time.Hour),
		WalletID: "01a1f3e0-5a2c-7d41-8b6e-3c9f0a7d2e55", TopUp: &event.TopUp{TopUpID: "01a23900-0000-7000-8000-000000000001", WalletID: "01a1f3e0-5a2c-7d41-8b6e-3c9f0a7d2e55", Amount: 1}}
	recent := old
	recent.ID, recent.OccurredAt = "01a23800-0000-7000-8000-000000000002", now.Add(-23*time.Hour)
	for _, ev := range []event.Event{old, recent} {
		if _, err := events.Record(t.Context(), ev); err != nil {
			t.Fatal(err)
		}
	}

	n, err := events.PruneActivity(t.Context(), 24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Errorf("deleted %d rows, want 1", n)
	}
	var left []string
	rows, err := d.owner.Query(t.Context(), "SELECT event_id::text FROM wallet_activity")
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		left = append(left, id)
	}
	if len(left) != 1 || left[0] != recent.ID {
		t.Errorf("rows left = %v, want only %s", left, recent.ID)
	}
	// processed_events is never pruned.
	var processed int
	if err := d.owner.QueryRow(t.Context(), "SELECT count(*) FROM processed_events").Scan(&processed); err != nil {
		t.Fatal(err)
	}
	if processed != 2 {
		t.Errorf("processed_events = %d, want 2", processed)
	}
}
