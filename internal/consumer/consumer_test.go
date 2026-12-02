package consumer

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fatah-illah/wallet-risk-service/internal/event"
	"github.com/fatah-illah/wallet-risk-service/internal/store"
)

// The two examples of docs/events.md, Section 3, and their Kafka key.
const (
	walletID = "01a1f3e0-5a2c-7d41-8b6e-3c9f0a7d2e55"

	transferEventID = "01a235d2-b14b-7b19-8d3a-c47e02f9165b"
	transferJSON    = `{"eventId":"01a235d2-b14b-7b19-8d3a-c47e02f9165b","eventType":"TransferCompleted","schemaVersion":1,"occurredAt":"2026-12-02T08:15:30.098Z","walletId":"01a1f3e0-5a2c-7d41-8b6e-3c9f0a7d2e55","payload":{"transferId":"01a235d2-b132-7a64-b0c7-2e8f41d9a6c3","fromWalletId":"01a1f3e0-5a2c-7d41-8b6e-3c9f0a7d2e55","toWalletId":"01a20b7c-93d1-7e08-9f24-58a1c6e0b3d7","amount":12500000,"currency":"IDR"}}`

	topUpEventID = "01a235cd-b12b-7f02-a4d8-91e6c3b05a7f"
	topUpJSON    = `{"eventId":"01a235cd-b12b-7f02-a4d8-91e6c3b05a7f","eventType":"TopUpCompleted","schemaVersion":1,"occurredAt":"2026-12-02T08:10:02.395Z","walletId":"01a1f3e0-5a2c-7d41-8b6e-3c9f0a7d2e55","payload":{"topUpId":"01a235cd-b11b-7c3e-9a51-6f0d2b7e4c18","walletId":"01a1f3e0-5a2c-7d41-8b6e-3c9f0a7d2e55","amount":15000000,"currency":"IDR"}}`
)

func TestValidEventsLandOnceWithMatchingActivity(t *testing.T) {
	f := newFixture(t)
	topUp := f.produce(t, walletID, []byte(topUpJSON))
	f.produce(t, walletID, []byte(transferJSON))

	c := f.start(t, f.events)
	waitFor(t, "2 processed events", func() bool { return c.Stats().Processed == 2 })
	if err := c.stop(t); err != nil {
		t.Fatalf("Run: %v", err)
	}

	type row struct {
		eventID, eventType, walletID, kind string
		amount                             int64
		occurredAt                         time.Time
	}
	rows, err := f.pool.Query(t.Context(), `
		SELECT p.event_id::text, p.event_type, a.wallet_id::text, a.kind, a.amount, a.occurred_at
		FROM processed_events p JOIN wallet_activity a USING (event_id) ORDER BY a.occurred_at`)
	if err != nil {
		t.Fatal(err)
	}
	var got []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.eventID, &r.eventType, &r.walletID, &r.kind, &r.amount, &r.occurredAt); err != nil {
			t.Fatal(err)
		}
		got = append(got, r)
	}
	want := []row{
		{topUpEventID, event.TypeTopUpCompleted, walletID, "TOPUP", 15000000, time.Date(2026, 12, 2, 8, 10, 2, 395e6, time.UTC)},
		{transferEventID, event.TypeTransferCompleted, walletID, "TRANSFER_OUT", 12500000, time.Date(2026, 12, 2, 8, 15, 30, 98e6, time.UTC)},
	}
	if len(got) != len(want) {
		t.Fatalf("rows = %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i].eventID != want[i].eventID || got[i].eventType != want[i].eventType || got[i].walletID != want[i].walletID ||
			got[i].kind != want[i].kind || got[i].amount != want[i].amount || !got[i].occurredAt.Equal(want[i].occurredAt) {
			t.Errorf("row %d = %+v, want %+v", i, got[i], want[i])
		}
	}
	if n := f.count(t, "processed_events"); n != 2 {
		t.Errorf("processed_events rows = %d, want 2", n)
	}
	// Both records are on the wallet's partition; the next offset to read is 2.
	if off := f.committed(t, topUp.Partition); off != 2 {
		t.Errorf("committed offset = %d, want 2", off)
	}
}

func TestSameEventIDTwiceIsStoredOnce(t *testing.T) {
	f := newFixture(t)
	r := f.produce(t, walletID, []byte(transferJSON))
	f.produce(t, walletID, []byte(transferJSON))

	c := f.start(t, f.events)
	waitFor(t, "both records handled", func() bool { s := c.Stats(); return s.Processed+s.Duplicate == 2 })
	if err := c.stop(t); err != nil {
		t.Fatalf("Run: %v", err)
	}

	if s := c.Stats(); s.Processed != 1 || s.Duplicate != 1 {
		t.Errorf("stats = %+v, want 1 processed and 1 duplicate", s)
	}
	for _, table := range []string{"processed_events", "wallet_activity"} {
		if n := f.count(t, table); n != 1 {
			t.Errorf("%s rows = %d, want 1", table, n)
		}
	}
	// The duplicate's offset is committed too.
	if off := f.committed(t, r.Partition); off != 2 {
		t.Errorf("committed offset = %d, want 2", off)
	}
}

func TestUnknownEventTypeIsRecordedSkippedAndCounted(t *testing.T) {
	f := newFixture(t)
	unknown := strings.Replace(transferJSON, `"TransferCompleted"`, `"WalletFrozen"`, 1)
	r := f.produce(t, walletID, []byte(unknown))

	c := f.start(t, f.events)
	waitFor(t, "the unknown type counted", func() bool { return c.Stats().SkippedUnknownType == 1 })
	if err := c.stop(t); err != nil {
		t.Fatalf("Run: %v", err)
	}

	var eventType string
	if err := f.pool.QueryRow(t.Context(), "SELECT event_type FROM processed_events WHERE event_id = $1", transferEventID).Scan(&eventType); err != nil {
		t.Fatalf("processed_events row: %v", err)
	}
	if eventType != "WalletFrozen" {
		t.Errorf("event_type = %q, want WalletFrozen", eventType)
	}
	if n := f.count(t, "wallet_activity"); n != 0 {
		t.Errorf("wallet_activity rows = %d, want 0", n)
	}
	if s := c.Stats(); s.Processed != 0 {
		t.Errorf("processed = %d, want 0", s.Processed)
	}
	if off := f.committed(t, r.Partition); off != 1 {
		t.Errorf("committed offset = %d, want 1", off)
	}
}

func TestInvalidMessagesDoNotStopThePartition(t *testing.T) {
	f := newFixture(t)
	// Same key, so all three are on one partition, in this order.
	first := f.produce(t, walletID, []byte(`{"eventId": not json`))
	f.produce(t, walletID, []byte(strings.Replace(topUpJSON, `"IDR"`, `"USD"`, 1)))
	f.produce(t, walletID, []byte(transferJSON))

	c := f.start(t, f.events)
	waitFor(t, "the valid event after two invalid ones", func() bool { return c.Stats().Processed == 1 })
	if err := c.stop(t); err != nil {
		t.Fatalf("Run: %v", err)
	}

	if s := c.Stats(); s.Invalid != 2 {
		t.Errorf("invalid = %d, want 2", s.Invalid)
	}
	var id string
	if err := f.pool.QueryRow(t.Context(), "SELECT event_id::text FROM processed_events").Scan(&id); err != nil || id != transferEventID {
		t.Errorf("processed_events = %q (%v), want only %s", id, err, transferEventID)
	}
	if off := f.committed(t, first.Partition); off != 3 {
		t.Errorf("committed offset = %d, want 3", off)
	}
}

// failingStore fails every call without touching the database, like a transaction that fails
// before it commits.
type failingStore struct {
	calls atomic.Int64
}

func (s *failingStore) Record(context.Context, event.Event) (store.Result, error) {
	s.calls.Add(1)
	return store.Result{}, errors.New("simulated transaction failure")
}

func TestFailedTransactionIsNotCommittedAndIsRedelivered(t *testing.T) {
	f := newFixture(t)
	r := f.produce(t, walletID, []byte(transferJSON))

	// The first member fails to record the event and stops.
	failing := &failingStore{}
	first := f.start(t, failing)
	select {
	case err := <-first.done:
		if err == nil || !strings.Contains(err.Error(), "simulated transaction failure") {
			t.Fatalf("Run = %v, want the store's error", err)
		}
		first.done <- err
	case <-time.After(30 * time.Second):
		t.Fatal("the consumer did not stop after the store failed")
	}
	if failing.calls.Load() != 1 {
		t.Errorf("store calls = %d, want 1", failing.calls.Load())
	}
	if off := f.committed(t, r.Partition); off != -1 {
		t.Errorf("committed offset after the failure = %d, want none", off)
	}

	// The next member of the group gets the same record and records it.
	second := f.start(t, f.events)
	waitFor(t, "the redelivered event to be processed", func() bool { return second.Stats().Processed == 1 })
	if err := second.stop(t); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if n := f.count(t, "processed_events"); n != 1 {
		t.Errorf("processed_events rows = %d, want 1", n)
	}
	if off := f.committed(t, r.Partition); off != 1 {
		t.Errorf("committed offset = %d, want 1", off)
	}
}

// gateStore holds the first Record call until released, so a test can start shutdown while a
// record is in flight.
type gateStore struct {
	Store
	entered chan struct{}
	release chan struct{}
	once    atomic.Bool
}

func (s *gateStore) Record(ctx context.Context, ev event.Event) (store.Result, error) {
	if s.once.CompareAndSwap(false, true) {
		close(s.entered)
		<-s.release
	}
	return s.Store.Record(ctx, ev)
}

func TestShutdownFinishesTheRecordInFlightCommitsAndLeavesTheGroup(t *testing.T) {
	f := newFixture(t)
	r := f.produce(t, walletID, []byte(topUpJSON))
	f.produce(t, walletID, []byte(transferJSON))

	gate := &gateStore{Store: f.events, entered: make(chan struct{}), release: make(chan struct{})}
	c := f.start(t, gate)
	select {
	case <-gate.entered:
	case <-time.After(30 * time.Second):
		t.Fatal("no record reached the store")
	}

	// Shutdown starts while the first record is in flight.
	c.cancel()
	time.Sleep(200 * time.Millisecond)
	close(gate.release)
	if err := c.stop(t); err != nil {
		t.Fatalf("Run: %v", err)
	}

	// The record in flight was finished and committed; the next one was left for later.
	if s := c.Stats(); s.Processed != 1 {
		t.Errorf("processed = %d, want 1", s.Processed)
	}
	if n := f.count(t, "processed_events"); n != 1 {
		t.Errorf("processed_events rows = %d, want 1", n)
	}
	if off := f.committed(t, r.Partition); off != 1 {
		t.Errorf("committed offset = %d, want 1", off)
	}

	groups, err := admin.DescribeGroups(t.Context(), f.group)
	if err != nil {
		t.Fatal(err)
	}
	g := groups[f.group]
	if g.Err != nil {
		t.Fatal(g.Err)
	}
	if g.State != "Empty" || len(g.Members) != 0 {
		t.Errorf("group state = %s with %d members, want Empty with none", g.State, len(g.Members))
	}

	// A new member resumes at the second record.
	next := f.start(t, f.events)
	waitFor(t, "the second record", func() bool { return next.Stats().Processed == 1 })
	if n := f.count(t, "processed_events"); n != 2 {
		t.Errorf("processed_events rows = %d, want 2", n)
	}
}

func TestOccurredAtIsStoredAtMicrosecondPrecision(t *testing.T) {
	f := newFixture(t)
	nanos := strings.Replace(topUpJSON, `"2026-12-02T08:10:02.395Z"`, `"2026-12-02T08:10:02.395123999Z"`, 1)
	f.produce(t, walletID, []byte(nanos))

	c := f.start(t, f.events)
	waitFor(t, "the event to be processed", func() bool { return c.Stats().Processed == 1 })

	var stored string
	if err := f.pool.QueryRow(t.Context(),
		`SELECT to_char(occurred_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') FROM wallet_activity`).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if stored != "2026-12-02T08:10:02.395123Z" {
		t.Errorf("stored occurred_at = %s, want 2026-12-02T08:10:02.395123Z (truncated to microseconds)", stored)
	}
}
