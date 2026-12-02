package store

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Fixed ids for the seeded rows. eventID is version 7, like real event ids.
const (
	eventID  = "01a235d2-b14b-7b19-8d3a-c47e02f9165b"
	event2ID = "01a235cd-b12b-7f02-a4d8-91e6c3b05a7f"
	walletID = "01a1f3e0-5a2c-7d41-8b6e-3c9f0a7d2e55"
	alertID  = "01a235d2-c000-7000-8000-000000000001"
)

// seed inserts, as the app role, one processed event with one alert and one activity row, and a
// second processed event with nothing else.
func seed(t *testing.T, app *pgxpool.Pool) {
	t.Helper()
	stmts := []string{
		`INSERT INTO processed_events (event_id, event_type) VALUES ('` + eventID + `', 'TransferCompleted'),
		                                                        ('` + event2ID + `', 'TopUpCompleted')`,
		`INSERT INTO alerts (id, rule, wallet_id, event_id, amount, details, occurred_at)
		 VALUES ('` + alertID + `', 'LARGE_TRANSFER', '` + walletID + `', '` + eventID + `', 12500000,
		         '{"thresholdIdr": 10000000}', '2026-12-02T08:15:30.098Z')`,
		`INSERT INTO wallet_activity (event_id, wallet_id, kind, amount, occurred_at)
		 VALUES ('` + eventID + `', '` + walletID + `', 'TRANSFER_OUT', 12500000, '2026-12-02T08:15:30.098Z')`,
	}
	for _, s := range stmts {
		if _, err := app.Exec(t.Context(), s); err != nil {
			t.Fatalf("seed: %v\n%s", err, s)
		}
	}
}

// execRolledBack runs stmt in a transaction that is always rolled back, so each case starts from
// the seeded rows.
func execRolledBack(ctx context.Context, pool *pgxpool.Pool, stmt string) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	_, err = tx.Exec(ctx, stmt)
	return err
}

func TestAppRolePrivileges(t *testing.T) {
	d := newDB(t)
	app := d.open(t)
	seed(t, app)

	const (
		allowed            = ""
		insufficientPriv   = "42501"
		restrictViolation  = "23001"
		uniqueViolation    = "23505"
		checkViolation     = "23514"
		foreignKeyViolated = "23503"
	)
	tests := []struct {
		name string
		stmt string
		want string
	}{
		// What the consumer, the API and the pruning job need.
		{"SELECT processed_events", "SELECT count(*) FROM processed_events", allowed},
		{"SELECT alerts", "SELECT count(*) FROM alerts", allowed},
		{"SELECT wallet_activity", "SELECT count(*) FROM wallet_activity", allowed},
		{"INSERT processed_events", "INSERT INTO processed_events (event_id, event_type) VALUES (uuidv7(), 'X')", allowed},
		{"INSERT alerts", "INSERT INTO alerts (rule, wallet_id, event_id, amount, occurred_at) VALUES ('VELOCITY', '" + walletID + "', '" + eventID + "', 1, now())", allowed},
		{"INSERT wallet_activity", "INSERT INTO wallet_activity (event_id, wallet_id, kind, amount, occurred_at) VALUES ('" + event2ID + "', '" + walletID + "', 'TOPUP', 1, now())", allowed},
		{"DELETE wallet_activity", "DELETE FROM wallet_activity WHERE occurred_at < now()", allowed},

		// alerts and processed_events are append-only for the app.
		{"UPDATE alerts", "UPDATE alerts SET amount = 1", insufficientPriv},
		{"DELETE alerts", "DELETE FROM alerts", insufficientPriv},
		{"TRUNCATE alerts", "TRUNCATE alerts", insufficientPriv},
		{"UPDATE processed_events", "UPDATE processed_events SET event_type = 'X'", insufficientPriv},
		{"DELETE processed_events", "DELETE FROM processed_events", insufficientPriv},
		{"TRUNCATE processed_events", "TRUNCATE processed_events", insufficientPriv},
		{"UPDATE wallet_activity", "UPDATE wallet_activity SET amount = 1", insufficientPriv},
		{"TRUNCATE wallet_activity", "TRUNCATE wallet_activity", insufficientPriv},

		// No DDL and no way around the triggers.
		{"CREATE TABLE", "CREATE TABLE x (id int)", insufficientPriv},
		{"CREATE TEMP TABLE", "CREATE TEMP TABLE x (id int)", insufficientPriv},
		{"CREATE FUNCTION", "CREATE FUNCTION f() RETURNS int LANGUAGE sql AS 'SELECT 1'", insufficientPriv},
		{"ALTER TABLE", "ALTER TABLE alerts ADD COLUMN x int", insufficientPriv},
		{"DISABLE TRIGGER", "ALTER TABLE alerts DISABLE TRIGGER alerts_append_only", insufficientPriv},
		{"DROP TABLE", "DROP TABLE alerts", insufficientPriv},
		{"CREATE INDEX", "CREATE INDEX ON alerts (rule)", insufficientPriv},
		{"session_replication_role", "SET session_replication_role = replica", insufficientPriv},
		{"read migrations table", "SELECT count(*) FROM goose_db_version", insufficientPriv},
		{"CREATE ROLE", "CREATE ROLE x", insufficientPriv},

		// Constraints.
		{"duplicate (rule, event_id)", "INSERT INTO alerts (rule, wallet_id, event_id, amount, occurred_at) VALUES ('LARGE_TRANSFER', '" + walletID + "', '" + eventID + "', 1, now())", uniqueViolation},
		{"unknown rule", "INSERT INTO alerts (rule, wallet_id, event_id, amount, occurred_at) VALUES ('OTHER', '" + walletID + "', '" + eventID + "', 1, now())", checkViolation},
		{"alert amount 0", "INSERT INTO alerts (rule, wallet_id, event_id, amount, occurred_at) VALUES ('VELOCITY', '" + walletID + "', '" + eventID + "', 0, now())", checkViolation},
		{"alert id not UUIDv7", "INSERT INTO alerts (id, rule, wallet_id, event_id, amount, occurred_at) VALUES (gen_random_uuid(), 'VELOCITY', '" + walletID + "', '" + eventID + "', 1, now())", checkViolation},
		{"alert for an unprocessed event", "INSERT INTO alerts (rule, wallet_id, event_id, amount, occurred_at) VALUES ('VELOCITY', '" + walletID + "', uuidv7(), 1, now())", foreignKeyViolated},
		{"details with ids and numbers", `INSERT INTO alerts (rule, wallet_id, event_id, amount, occurred_at, details) VALUES ('VELOCITY', '` + walletID + `', '` + eventID + `', 1, now(), '{"count": 5, "windowSeconds": 600, "transferIds": ["` + eventID + `", "` + event2ID + `"], "window": {"start": 1764663330}}')`, allowed},
		{"details with free text", `INSERT INTO alerts (rule, wallet_id, event_id, amount, occurred_at, details) VALUES ('VELOCITY', '` + walletID + `', '` + eventID + `', 1, now(), '{"note": "Budi Santoso"}')`, checkViolation},
		{"details with nested text", `INSERT INTO alerts (rule, wallet_id, event_id, amount, occurred_at, details) VALUES ('VELOCITY', '` + walletID + `', '` + eventID + `', 1, now(), '{"a": [{"b": "x"}]}')`, checkViolation},
		{"details with a boolean", `INSERT INTO alerts (rule, wallet_id, event_id, amount, occurred_at, details) VALUES ('VELOCITY', '` + walletID + `', '` + eventID + `', 1, now(), '{"flag": true}')`, checkViolation},
		{"details not an object", `INSERT INTO alerts (rule, wallet_id, event_id, amount, occurred_at, details) VALUES ('VELOCITY', '` + walletID + `', '` + eventID + `', 1, now(), '[1, 2]')`, checkViolation},
		{"unknown activity kind", "INSERT INTO wallet_activity (event_id, wallet_id, kind, amount, occurred_at) VALUES ('" + event2ID + "', '" + walletID + "', 'TRANSFER_IN', 1, now())", checkViolation},
		{"negative activity amount", "INSERT INTO wallet_activity (event_id, wallet_id, kind, amount, occurred_at) VALUES ('" + event2ID + "', '" + walletID + "', 'TOPUP', -1, now())", checkViolation},
		{"empty event type", "INSERT INTO processed_events (event_id, event_type) VALUES (uuidv7(), '')", checkViolation},
		{"duplicate event id", "INSERT INTO processed_events (event_id, event_type) VALUES ('" + eventID + "', 'TransferCompleted')", uniqueViolation},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := sqlStateOf(execRolledBack(t.Context(), app, tt.stmt)); got != tt.want {
				t.Errorf("%s\ngot SQLSTATE %q, want %q", tt.stmt, got, tt.want)
			}
		})
	}

	// The owner can do anything the grants allow it, but the triggers still keep alerts and
	// processed_events append-only.
	ownerTests := []struct {
		name string
		stmt string
	}{
		{"UPDATE alerts", "UPDATE alerts SET amount = 1"},
		{"DELETE alerts", "DELETE FROM alerts"},
		{"TRUNCATE alerts", "TRUNCATE alerts CASCADE"},
		{"UPDATE processed_events", "UPDATE processed_events SET event_type = 'X'"},
		{"DELETE processed_events", "DELETE FROM processed_events WHERE event_id = '" + event2ID + "'"},
		{"TRUNCATE processed_events", "TRUNCATE processed_events CASCADE"},
	}
	for _, tt := range ownerTests {
		t.Run("owner "+tt.name, func(t *testing.T) {
			if got := sqlStateOf(execRolledBack(t.Context(), d.owner, tt.stmt)); got != restrictViolation {
				t.Errorf("%s\ngot SQLSTATE %q, want %q (append-only trigger)", tt.stmt, got, restrictViolation)
			}
		})
	}
}

func TestAlertIDDefaultsToUUIDv7(t *testing.T) {
	app := newDB(t).open(t)
	seed(t, app)
	var version int
	err := app.QueryRow(t.Context(), `
		INSERT INTO alerts (rule, wallet_id, event_id, amount, occurred_at)
		VALUES ('VELOCITY', $1, $2, 1, now()) RETURNING uuid_extract_version(id)`,
		walletID, eventID).Scan(&version)
	if err != nil {
		t.Fatal(err)
	}
	if version != 7 {
		t.Errorf("default id version = %d, want 7", version)
	}
}
