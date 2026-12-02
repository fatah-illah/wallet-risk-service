package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrNotFound means no row has the given id.
var ErrNotFound = errors.New("not found")

// Alert is one row of alerts.
type Alert struct {
	ID         string
	Rule       string
	WalletID   string
	EventID    string
	Amount     int64
	Details    json.RawMessage // as stored (jsonb)
	OccurredAt time.Time
	CreatedAt  time.Time
}

// Position is a place in the alerts' sort order, newest first by (occurred_at, id).
type Position struct {
	OccurredAt time.Time
	ID         string
}

// AlertQuery selects one page of alerts. Empty and nil fields do not filter.
type AlertQuery struct {
	WalletID string
	Rule     string
	From     *time.Time // occurred_at >= From
	To       *time.Time // occurred_at < To
	After    *Position  // only alerts after this position, i.e. older
	Limit    int
}

// Alerts reads alerts. It runs as the app role, which may only SELECT and INSERT.
type Alerts struct {
	pool *pgxpool.Pool
}

// NewAlerts returns an Alerts that reads through pool.
func NewAlerts(pool *pgxpool.Pool) *Alerts {
	return &Alerts{pool: pool}
}

const alertColumns = `id::text, rule, wallet_id::text, event_id::text, amount, details, occurred_at, created_at`

// List returns up to q.Limit alerts matching q, newest first by (occurred_at, id). The order is
// total (id breaks ties between equal occurred_at), so keyset pages never overlap or skip. It is
// served by alerts_occurred_at_id_idx, or alerts_wallet_id_occurred_at_id_idx with a wallet.
func (a *Alerts) List(ctx context.Context, q AlertQuery) ([]Alert, error) {
	var where []string
	var args []any
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	if q.WalletID != "" {
		where = append(where, "wallet_id = "+arg(q.WalletID))
	}
	if q.Rule != "" {
		where = append(where, "rule = "+arg(q.Rule))
	}
	if q.From != nil {
		where = append(where, "occurred_at >= "+arg(*q.From))
	}
	if q.To != nil {
		where = append(where, "occurred_at < "+arg(*q.To))
	}
	if q.After != nil {
		// A row comparison, so the index can start right after the position.
		where = append(where, "(occurred_at, id) < ("+arg(q.After.OccurredAt)+", "+arg(q.After.ID)+"::uuid)")
	}
	sql := "SELECT " + alertColumns + " FROM alerts"
	if len(where) > 0 {
		sql += " WHERE " + strings.Join(where, " AND ")
	}
	sql += " ORDER BY occurred_at DESC, id DESC LIMIT " + arg(q.Limit)

	rows, err := a.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, fmt.Errorf("list alerts: %w", err)
	}
	alerts, err := pgx.CollectRows(rows, scanAlert)
	if err != nil {
		return nil, fmt.Errorf("list alerts: %w", err)
	}
	return alerts, nil
}

// Get returns the alert with the given id (a canonical UUID), or ErrNotFound.
func (a *Alerts) Get(ctx context.Context, id string) (Alert, error) {
	rows, err := a.pool.Query(ctx, "SELECT "+alertColumns+" FROM alerts WHERE id = $1", id)
	if err != nil {
		return Alert{}, fmt.Errorf("get alert: %w", err)
	}
	alert, err := pgx.CollectExactlyOneRow(rows, scanAlert)
	if errors.Is(err, pgx.ErrNoRows) {
		return Alert{}, ErrNotFound
	}
	if err != nil {
		return Alert{}, fmt.Errorf("get alert: %w", err)
	}
	return alert, nil
}

func scanAlert(r pgx.CollectableRow) (Alert, error) {
	var a Alert
	err := r.Scan(&a.ID, &a.Rule, &a.WalletID, &a.EventID, &a.Amount, &a.Details, &a.OccurredAt, &a.CreatedAt)
	a.OccurredAt, a.CreatedAt = a.OccurredAt.UTC(), a.CreatedAt.UTC()
	return a, err
}
