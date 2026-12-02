package consumer

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/fatah-illah/wallet-risk-service/internal/event"
	"github.com/fatah-illah/wallet-risk-service/internal/rules"
	"github.com/fatah-illah/wallet-risk-service/internal/store"
)

// Crash-point tests (docs/PLAN.md, "Crash-point tests" and Step B10). The store and the offset
// committer are wrapped so that, at a chosen point, the consumer "dies": from then on nothing it
// does reaches the database or the group's offsets, as if the process were gone. The test then
// stops it and starts a new member with the real store and committer, as a restart would.
//
// The dead member still leaves the group when stopped; a killed process does not, and its
// partitions move only when its session times out. That changes when the next member gets the
// partitions, not what it reads: it starts from the last committed offset either way.

// A third event after the docs/events.md pair, on the same wallet (so the same partition): a small
// transfer that raises no alert (TOPUP_THEN_DRAIN already fired for this top-up's window).
const (
	laterTransferEventID = "01a235d6-0000-7000-8000-000000000001"
	laterTransferJSON    = `{"eventId":"01a235d6-0000-7000-8000-000000000001","eventType":"TransferCompleted","schemaVersion":1,"occurredAt":"2026-12-02T08:16:00.000Z","walletId":"01a1f3e0-5a2c-7d41-8b6e-3c9f0a7d2e55","payload":{"transferId":"01a235d6-0000-7000-8000-000000000002","fromWalletId":"01a1f3e0-5a2c-7d41-8b6e-3c9f0a7d2e55","toWalletId":"01a20b7c-93d1-7e08-9f24-58a1c6e0b3d7","amount":100000,"currency":"IDR"}}`
)

var errDead = errors.New("simulated crash: the process is gone")

// crash is the moment the simulated process dies.
type crash struct {
	dead atomic.Bool
	at   chan struct{} // closed when it dies
	once sync.Once
}

func newCrash() *crash { return &crash{at: make(chan struct{})} }

func (c *crash) die() {
	c.once.Do(func() {
		c.dead.Store(true)
		close(c.at)
	})
}

func (c *crash) wait(t *testing.T) {
	t.Helper()
	select {
	case <-c.at:
	case <-time.After(30 * time.Second):
		t.Fatal("the crash point was never reached")
	}
}

// crashStore dies when asked to record dieOn, before calling the real store: that event's
// transaction never commits. (A real crash in the middle of the transaction ends the same way:
// PostgreSQL rolls back a transaction whose connection is gone.) Once dead, it writes nothing and
// its pings fail, so the worker treats every later record as an outage: retried, never
// dead-lettered.
type crashStore struct {
	Store
	c     *crash
	dieOn string // an eventId; empty: never dies here
}

func (s *crashStore) Record(ctx context.Context, ev event.Event) (store.Result, error) {
	if s.c.dead.Load() {
		return store.Result{}, errDead
	}
	if s.dieOn != "" && ev.ID == s.dieOn {
		s.c.die()
		return store.Result{}, errDead
	}
	return s.Store.Record(ctx, ev)
}

func (s *crashStore) Ping(ctx context.Context) error {
	if s.c.dead.Load() {
		return errDead
	}
	return s.Store.Ping(ctx)
}

// crashCommitter dies at the first commit that would cover dieAt, without committing it: that
// record's transaction has committed, its offset has not. Once dead, it commits nothing.
type crashCommitter struct {
	Committer
	c     *crash
	dieAt *kgo.Record // nil: never dies here
}

func (cc *crashCommitter) CommitRecords(ctx context.Context, rs ...*kgo.Record) error {
	if cc.c.dead.Load() {
		return errDead
	}
	for _, r := range rs {
		if cc.dieAt != nil && r.Topic == cc.dieAt.Topic && r.Partition == cc.dieAt.Partition && r.Offset >= cc.dieAt.Offset {
			cc.c.die()
			return errDead
		}
	}
	return cc.Committer.CommitRecords(ctx, rs...)
}

// crashed starts a member whose store and committer die as configured, waits for the crash, and
// stops what is left of it.
func (f fixture) crashed(t *testing.T, cr *crash, s *crashStore, dieAtCommitOf *kgo.Record) *running {
	t.Helper()
	first := f.startWrapped(t, s, func(c Committer) Committer {
		return &crashCommitter{Committer: c, c: cr, dieAt: dieAtCommitOf}
	})
	cr.wait(t)
	if err := first.stop(t); err != nil {
		t.Fatalf("Run: %v", err)
	}
	return first
}

func (f fixture) recorded(t *testing.T, eventID string) bool {
	t.Helper()
	var n int
	if err := f.pool.QueryRow(t.Context(), "SELECT count(*) FROM processed_events WHERE event_id = $1", eventID).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n == 1
}

// startOffset is where the next member starts reading: the committed offset, or 0 if none.
func (f fixture) startOffset(t *testing.T, partition int32) int64 {
	t.Helper()
	return max(f.committed(t, partition), 0)
}

// produceCrashEvents publishes the events.md top-up and transfer (the transfer raises
// LARGE_TRANSFER and TOPUP_THEN_DRAIN) and a later small transfer, all on one partition, and
// returns the transfer, the record the tests crash on.
func (f fixture) produceCrashEvents(t *testing.T) *kgo.Record {
	t.Helper()
	f.produce(t, walletID, []byte(topUpJSON))
	target := f.produce(t, walletID, []byte(transferJSON))
	f.produce(t, walletID, []byte(laterTransferJSON))
	return target
}

// checkAllRecordedOnce checks the end state after the restart: the three events once each, the
// transfer's two alerts once each, and every offset committed.
func (f fixture) checkAllRecordedOnce(t *testing.T, target *kgo.Record) {
	t.Helper()
	waitFor(t, "every offset to be committed", func() bool { return f.committed(t, target.Partition) == 3 })
	for _, id := range []string{topUpEventID, transferEventID, laterTransferEventID} {
		if !f.recorded(t, id) {
			t.Errorf("event %s was lost: not in processed_events after the restart", id)
		}
	}
	for _, table := range []string{"processed_events", "wallet_activity"} {
		if n := f.count(t, table); n != 3 {
			t.Errorf("%s rows = %d, want 3", table, n)
		}
	}
	got := f.alerts(t)
	seen := map[string]bool{}
	for _, a := range got {
		k := a.rule + " " + a.eventID
		if seen[k] {
			t.Errorf("duplicate alert %s", k)
		}
		seen[k] = true
	}
	if len(got) != 2 || !seen[rules.LargeTransfer+" "+transferEventID] || !seen[rules.TopUpThenDrain+" "+transferEventID] {
		t.Errorf("alerts = %+v, want LARGE_TRANSFER and TOPUP_THEN_DRAIN on %s, once each", got, transferEventID)
	}
}

// (a) The process dies after the event's transaction has committed but before its offset is
// committed. The restarted member reads it again: it must be skipped as a duplicate, with no
// second processed_events row and no second alert.
func TestCrashAfterTheDBCommitBeforeTheOffsetCommitAddsNoDuplicate(t *testing.T) {
	f := newFixture(t)
	target := f.produceCrashEvents(t)

	cr := newCrash()
	first := f.crashed(t, cr, &crashStore{Store: f.events, c: cr}, target)

	// The crash point: the transfer and its alerts are in the database, its offset is not
	// committed, so the next member reads it again.
	if !f.recorded(t, transferEventID) {
		t.Fatal("the transfer's transaction did not commit before the crash")
	}
	if s := first.Stats(); s.Alerts != 2 {
		t.Fatalf("alerts raised before the crash = %d, want 2", s.Alerts)
	}
	from := f.startOffset(t, target.Partition)
	if from > target.Offset {
		t.Fatalf("committed offset %d is past the transfer (offset %d): it would not be redelivered", from, target.Offset)
	}
	before := f.count(t, "processed_events")
	alertsBefore := f.alerts(t)

	second := f.start(t, f.events)
	redelivered := 3 - from
	waitFor(t, "the redelivered records", func() bool { s := second.Stats(); return s.Processed+s.Duplicate == redelivered })

	// Everything already recorded comes back as a duplicate, the transfer included.
	s := second.Stats()
	if wantDup := int64(before) - from; s.Duplicate != wantDup || s.Duplicate < 1 {
		t.Errorf("after the restart: %d duplicates, want %d (the records recorded but not committed)", s.Duplicate, wantDup)
	}
	if s.Alerts != 0 {
		t.Errorf("after the restart: %d alerts raised, want 0", s.Alerts)
	}
	f.checkAllRecordedOnce(t, target)
	if got := f.alerts(t); len(got) != len(alertsBefore) {
		t.Errorf("alerts after the restart = %d, before = %d", len(got), len(alertsBefore))
	}
}

// (b) The process dies before the event's transaction commits. Nothing of it is in the database,
// and its offset must not have been committed either: the restarted member reads it again and
// records it. With the offset committed before the transaction (the bug this guards against),
// the restarted member starts after it and the event is lost.
func TestCrashBeforeTheDBCommitLosesNothing(t *testing.T) {
	f := newFixture(t)
	target := f.produceCrashEvents(t)

	cr := newCrash()
	f.crashed(t, cr, &crashStore{Store: f.events, c: cr, dieOn: transferEventID}, nil)

	if f.recorded(t, transferEventID) {
		t.Fatal("the transfer was recorded, but the crash came before its transaction committed")
	}
	if n := f.count(t, "alerts"); n != 0 {
		t.Fatalf("alerts after the crash = %d, want 0", n)
	}
	if from := f.startOffset(t, target.Partition); from > target.Offset {
		// Not fatal: the restart below shows the consequence, the lost event.
		t.Errorf("committed offset %d is past the transfer (offset %d), whose transaction never committed", from, target.Offset)
	}

	second := f.start(t, f.events)
	waitFor(t, "the restarted member to reach the end of the partition", func() bool {
		return f.committed(t, target.Partition) == 3
	})
	if !f.recorded(t, transferEventID) {
		t.Fatalf("event %s was lost: its offset was committed but it never reached the database", transferEventID)
	}
	if s := second.Stats(); s.Alerts != 2 {
		t.Errorf("alerts raised after the restart = %d, want 2", s.Alerts)
	}
	f.checkAllRecordedOnce(t, target)
}
