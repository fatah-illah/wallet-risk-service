package store

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/fatah-illah/wallet-risk-service/internal/event"
	"github.com/fatah-illah/wallet-risk-service/internal/rules"
)

// Events writes consumed events, and the alerts they raise, to the database.
type Events struct {
	pool  *pgxpool.Pool
	rules rules.Config
}

// NewEvents returns an Events that writes through pool and evaluates rules with cfg.
func NewEvents(pool *pgxpool.Pool, cfg rules.Config) *Events {
	return &Events{pool: pool, rules: cfg}
}

// Result is what Record did with an event.
type Result struct {
	// Duplicate is true when the eventId was already recorded; nothing was written.
	Duplicate bool
	// Alerts are the rules that raised an alert, in insert order.
	Alerts []string
}

// Record handles ev in one transaction:
//  1. its processed_events row (a duplicate eventId ends here, writing nothing);
//  2. for a known type, its wallet_activity row;
//  3. the wallet's history and recent alerts within the longest rule window on both sides of
//     occurredAt, the rules, and the alerts they raise.
//
// The dedup row, the activity and the alerts commit or roll back together. Events of one wallet
// are on one partition, which the consumer handles one record at a time, so no other
// transaction writes this wallet's rows meanwhile.
func (e *Events) Record(ctx context.Context, ev event.Event) (Result, error) {
	var res Result
	err := pgx.BeginFunc(ctx, e.pool, func(tx pgx.Tx) error {
		res = Result{}
		tag, err := tx.Exec(ctx,
			`INSERT INTO processed_events (event_id, event_type) VALUES ($1, $2)
			 ON CONFLICT (event_id) DO NOTHING`, ev.ID, ev.Type)
		if err != nil {
			return fmt.Errorf("insert processed_events: %w", err)
		}
		if tag.RowsAffected() == 0 {
			res.Duplicate = true
			return nil // a redelivery: nothing else to write
		}

		act, ok := rules.ActivityOf(ev)
		if !ok {
			return nil // unknown type: recorded and skipped
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO wallet_activity (event_id, wallet_id, kind, amount, occurred_at)
			 VALUES ($1, $2, $3, $4, $5)`, act.EventID, ev.WalletID, act.Kind, act.Amount, act.OccurredAt); err != nil {
			return fmt.Errorf("insert wallet_activity: %w", err)
		}

		w := e.rules.LongestWindow()
		from, to := ev.OccurredAt.Add(-w), ev.OccurredAt.Add(w)
		history, err := loadHistory(ctx, tx, ev, from, to)
		if err != nil {
			return err
		}
		recent, err := loadRecentAlerts(ctx, tx, ev.WalletID, from, to)
		if err != nil {
			return err
		}

		for _, c := range rules.Evaluate(ev, history, recent, e.rules) {
			details, err := json.Marshal(c.Details)
			if err != nil {
				return fmt.Errorf("encode %s details: %w", c.Rule, err)
			}
			if _, err := tx.Exec(ctx,
				`INSERT INTO alerts (rule, wallet_id, event_id, amount, details, occurred_at)
				 VALUES ($1, $2, $3, $4, $5, $6)`, c.Rule, ev.WalletID, ev.ID, c.Amount, details, ev.OccurredAt); err != nil {
				return fmt.Errorf("insert %s alert: %w", c.Rule, err)
			}
			res.Alerts = append(res.Alerts, c.Rule)
		}
		return nil
	})
	if err != nil {
		return Result{}, err
	}
	return res, nil
}

// loadHistory returns the wallet's other activity with from <= occurred_at <= to. The rules sort
// it themselves; the ORDER BY only makes the query's output stable.
func loadHistory(ctx context.Context, tx pgx.Tx, ev event.Event, from, to time.Time) ([]rules.Activity, error) {
	rows, err := tx.Query(ctx,
		`SELECT event_id::text, kind, amount, occurred_at FROM wallet_activity
		 WHERE wallet_id = $1 AND occurred_at BETWEEN $2 AND $3 AND event_id <> $4
		 ORDER BY occurred_at, event_id`, ev.WalletID, from, to, ev.ID)
	if err != nil {
		return nil, fmt.Errorf("load history: %w", err)
	}
	history, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (rules.Activity, error) {
		var a rules.Activity
		err := r.Scan(&a.EventID, &a.Kind, &a.Amount, &a.OccurredAt)
		return a, err
	})
	if err != nil {
		return nil, fmt.Errorf("load history: %w", err)
	}
	return history, nil
}

// loadRecentAlerts returns the wallet's alerts with from <= occurred_at <= to.
func loadRecentAlerts(ctx context.Context, tx pgx.Tx, walletID string, from, to time.Time) ([]rules.PastAlert, error) {
	rows, err := tx.Query(ctx,
		`SELECT rule, occurred_at FROM alerts
		 WHERE wallet_id = $1 AND occurred_at BETWEEN $2 AND $3`, walletID, from, to)
	if err != nil {
		return nil, fmt.Errorf("load recent alerts: %w", err)
	}
	recent, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (rules.PastAlert, error) {
		var a rules.PastAlert
		err := r.Scan(&a.Rule, &a.OccurredAt)
		return a, err
	})
	if err != nil {
		return nil, fmt.Errorf("load recent alerts: %w", err)
	}
	return recent, nil
}

// PruneActivity deletes wallet_activity rows whose occurred_at is more than retention before the
// database's current time, and returns how many it deleted. processed_events and alerts are
// never pruned.
func (e *Events) PruneActivity(ctx context.Context, retention time.Duration) (int64, error) {
	tag, err := e.pool.Exec(ctx,
		`DELETE FROM wallet_activity WHERE occurred_at < now() - $1::interval`, retention)
	if err != nil {
		return 0, fmt.Errorf("prune wallet_activity: %w", err)
	}
	return tag.RowsAffected(), nil
}

// RunPruner calls PruneActivity at once and then every interval until ctx is cancelled. A failed
// run is logged and retried at the next tick; it never stops the service.
func (e *Events) RunPruner(ctx context.Context, retention, interval time.Duration, log *slog.Logger) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		n, err := e.PruneActivity(ctx, retention)
		switch {
		case err != nil && ctx.Err() == nil:
			log.Warn("activity pruning failed", "error", err)
		case err == nil:
			log.Info("activity pruned", "deleted", n, "retention", retention.String())
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
