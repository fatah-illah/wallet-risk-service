package consumer

import (
	"fmt"
	"testing"
	"time"

	"github.com/fatah-illah/wallet-risk-service/internal/rules"
)

// alertRow is one row of alerts, with the details fields the tests look at.
type alertRow struct {
	rule, eventID, walletID string
	amount                  int64
	details                 map[string]any
}

func (f fixture) alerts(t *testing.T) []alertRow {
	t.Helper()
	rows, err := f.pool.Query(t.Context(),
		`SELECT rule, event_id::text, wallet_id::text, amount, details FROM alerts ORDER BY created_at, id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []alertRow
	for rows.Next() {
		var a alertRow
		if err := rows.Scan(&a.rule, &a.eventID, &a.walletID, &a.amount, &a.details); err != nil {
			t.Fatal(err)
		}
		out = append(out, a)
	}
	return out
}

func TestEventsRaiseTheExpectedAlerts(t *testing.T) {
	f := newFixture(t)
	// events.md: a 15,000,000 top-up, then 5 minutes later a 12,500,000 transfer (83% of it).
	f.produce(t, walletID, []byte(topUpJSON))
	f.produce(t, walletID, []byte(transferJSON))

	c := f.start(t, f.events)
	waitFor(t, "both events", func() bool { return c.Stats().Processed == 2 })

	got := f.alerts(t)
	if len(got) != 2 {
		t.Fatalf("alerts = %+v, want LARGE_TRANSFER and TOPUP_THEN_DRAIN", got)
	}
	large, drain := got[0], got[1]
	if large.rule != rules.LargeTransfer || large.eventID != transferEventID || large.walletID != walletID || large.amount != 12_500_000 ||
		large.details["transferId"] != "01a235d2-b132-7a64-b0c7-2e8f41d9a6c3" || large.details["minAmount"] != float64(10_000_000) {
		t.Errorf("LARGE_TRANSFER alert = %+v", large)
	}
	if drain.rule != rules.TopUpThenDrain || drain.eventID != transferEventID || drain.amount != 12_500_000 ||
		drain.details["topUpEventId"] != topUpEventID || drain.details["topUpAmount"] != float64(15_000_000) ||
		drain.details["drainedAmount"] != float64(12_500_000) || drain.details["transferCount"] != float64(1) {
		t.Errorf("TOPUP_THEN_DRAIN alert = %+v", drain)
	}
	if s := c.Stats(); s.Alerts != 2 {
		t.Errorf("alerts counted = %d, want 2", s.Alerts)
	}
}

func TestRedeliveredEventRaisesNoDuplicateAlert(t *testing.T) {
	f := newFixture(t)
	f.produce(t, walletID, []byte(transferJSON)) // a LARGE_TRANSFER
	f.produce(t, walletID, []byte(transferJSON))

	c := f.start(t, f.events)
	waitFor(t, "both records", func() bool { s := c.Stats(); return s.Processed+s.Duplicate == 2 })
	if err := c.stop(t); err != nil {
		t.Fatalf("Run: %v", err)
	}

	// A later member of the group, given the same event again, adds nothing either.
	f.produce(t, walletID, []byte(transferJSON))
	again := f.start(t, f.events)
	waitFor(t, "the third copy", func() bool { return again.Stats().Duplicate == 1 })

	if got := f.alerts(t); len(got) != 1 || got[0].rule != rules.LargeTransfer {
		t.Errorf("alerts = %+v, want one LARGE_TRANSFER", got)
	}
}

func TestBurstOf20TransfersRaisesOneVelocityAlert(t *testing.T) {
	f := newFixture(t)
	start := time.Date(2026, 12, 2, 9, 0, 0, 0, time.UTC)
	var ids []string
	for i := 1; i <= 20; i++ {
		id := fmt.Sprintf("01a23600-0000-7000-8000-%012d", i)
		ids = append(ids, id)
		value := fmt.Sprintf(`{"eventId":%q,"eventType":"TransferCompleted","schemaVersion":1,"occurredAt":%q,"walletId":%q,`+
			`"payload":{"transferId":"01a23700-0000-7000-8000-%012d","fromWalletId":%q,"toWalletId":"01a20b7c-93d1-7e08-9f24-58a1c6e0b3d7","amount":100000,"currency":"IDR"}}`,
			id, start.Add(time.Duration(i)*time.Second).Format("2006-01-02T15:04:05.000Z"), walletID, i, walletID)
		f.produce(t, walletID, []byte(value))
	}

	c := f.start(t, f.events)
	waitFor(t, "20 transfers", func() bool { return c.Stats().Processed == 20 })

	got := f.alerts(t)
	if len(got) != 1 {
		t.Fatalf("alerts = %d (%+v), want exactly one VELOCITY", len(got), got)
	}
	// Raised by the 5th transfer, listing the first five.
	a := got[0]
	if a.rule != rules.Velocity || a.eventID != ids[4] || a.details["count"] != float64(5) {
		t.Errorf("alert = %+v, want VELOCITY on the 5th transfer with count 5", a)
	}
	listed, ok := a.details["transferEventIds"].([]any)
	if !ok || len(listed) != 5 || listed[0] != ids[0] || listed[4] != ids[4] {
		t.Errorf("transferEventIds = %v, want the first five ids", a.details["transferEventIds"])
	}
}
