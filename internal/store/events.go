package store

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/fatah-illah/wallet-risk-service/internal/event"
)

// Activity kinds of wallet_activity.
const (
	KindTopUp       = "TOPUP"
	KindTransferOut = "TRANSFER_OUT"
)

// Events writes consumed events to the database.
type Events struct {
	pool *pgxpool.Pool
}

// NewEvents returns an Events that writes through pool.
func NewEvents(pool *pgxpool.Pool) *Events {
	return &Events{pool: pool}
}

// Record stores ev in one transaction: its processed_events row, then (for a known type) its
// wallet_activity row. It returns false, having written nothing, if the eventId was already
// recorded; the dedup row and the effects commit or roll back together.
func (e *Events) Record(ctx context.Context, ev event.Event) (inserted bool, err error) {
	err = pgx.BeginFunc(ctx, e.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx,
			`INSERT INTO processed_events (event_id, event_type) VALUES ($1, $2)
			 ON CONFLICT (event_id) DO NOTHING`, ev.ID, ev.Type)
		if err != nil {
			return fmt.Errorf("insert processed_events: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return nil // a redelivery: nothing else to write
		}
		inserted = true

		walletID, kind, amount, ok := activity(ev)
		if !ok {
			return nil // unknown type: recorded and skipped
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO wallet_activity (event_id, wallet_id, kind, amount, occurred_at)
			 VALUES ($1, $2, $3, $4, $5)`, ev.ID, walletID, kind, amount, ev.OccurredAt); err != nil {
			return fmt.Errorf("insert wallet_activity: %w", err)
		}
		return nil
	})
	if err != nil {
		return false, err
	}
	return inserted, nil
}

// activity is the wallet_activity row of a known event: a top-up of the topped-up wallet, or an
// outgoing transfer of the source wallet.
func activity(ev event.Event) (walletID, kind string, amount int64, ok bool) {
	switch {
	case ev.TopUp != nil:
		return ev.TopUp.WalletID, KindTopUp, ev.TopUp.Amount, true
	case ev.Transfer != nil:
		return ev.Transfer.FromWalletID, KindTransferOut, ev.Transfer.Amount, true
	}
	return "", "", 0, false
}
