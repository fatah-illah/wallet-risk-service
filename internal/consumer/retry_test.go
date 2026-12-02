package consumer

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fatah-illah/wallet-risk-service/internal/event"
	"github.com/fatah-illah/wallet-risk-service/internal/store"
)

func TestPoisonMessagesGoToTheDLQAndThePartitionContinues(t *testing.T) {
	f := newFixture(t)
	// Same key, so all three are on one partition, in this order.
	notJSON := []byte(`{"eventId": not json`)
	usd := []byte(strings.Replace(topUpJSON, `"IDR"`, `"USD"`, 1))
	first := f.produce(t, walletID, notJSON)
	second := f.produce(t, walletID, usd)
	f.produce(t, walletID, []byte(transferJSON))

	c := f.start(t, f.events)
	waitFor(t, "the valid event after two poison messages", func() bool { return c.Stats().Processed == 1 })
	if err := c.stop(t); err != nil {
		t.Fatalf("Run: %v", err)
	}

	if s := c.Stats(); s.Invalid != 2 || s.DLQ != 2 || s.Retries != 0 {
		t.Errorf("stats = %+v, want 2 invalid, 2 DLQ writes, no retries", s)
	}
	dlq := f.dlqRecords(t, 2)
	if len(dlq) != 2 {
		t.Fatalf("DLQ holds %d records, want 2", len(dlq))
	}
	for i, want := range []struct {
		value []byte
		code  string
		off   int64
	}{{notJSON, event.CodeInvalidJSON, first.Offset}, {usd, event.CodeInvalidValue, second.Offset}} {
		r := dlq[i]
		if string(r.Key) != walletID || string(r.Value) != string(want.value) {
			t.Errorf("DLQ record %d: key %q value %q, want the original key and value", i, r.Key, r.Value)
		}
		wantHeaders := map[string]string{
			HeaderErrorClass: "poison", HeaderErrorCode: want.code, HeaderAttempts: "1",
			HeaderOriginalTopic: f.topic, HeaderOriginalPartition: strconv.Itoa(int(first.Partition)),
			HeaderOriginalOffset: strconv.FormatInt(want.off, 10),
		}
		if got := headers(r); fmt.Sprint(got) != fmt.Sprint(wantHeaders) {
			t.Errorf("DLQ record %d headers = %v, want %v", i, got, wantHeaders)
		}
	}
	if f.count(t, "processed_events") != 1 {
		t.Error("the valid event was not recorded")
	}
	if off := f.committed(t, first.Partition); off != 3 {
		t.Errorf("committed offset = %d, want 3", off)
	}
}

// failingStore fails Record for one event id with err, and delegates everything else.
type failingStore struct {
	Store
	eventID string
	err     error
	calls   atomic.Int64
}

func (s *failingStore) Record(ctx context.Context, ev event.Event) (store.Result, error) {
	if ev.ID != s.eventID {
		return s.Store.Record(ctx, ev)
	}
	s.calls.Add(1)
	return store.Result{}, s.err
}

func TestPersistentProcessingErrorGoesToTheDLQAfter5Attempts(t *testing.T) {
	f := newFixture(t)
	bad := f.produce(t, walletID, []byte(transferJSON))
	f.produce(t, walletID, []byte(topUpJSON))

	// A processing error while the database answers pings.
	s := &failingStore{Store: f.events, eventID: transferEventID, err: errors.New("simulated processing error")}
	c := f.start(t, s)
	waitFor(t, "the next event after the dead-lettered one", func() bool { return c.Stats().Processed == 1 })
	if err := c.stop(t); err != nil {
		t.Fatalf("Run: %v", err)
	}

	if n := s.calls.Load(); n != 5 {
		t.Errorf("attempts = %d, want 5", n)
	}
	if st := c.Stats(); st.Retries != 4 || st.DLQ != 1 {
		t.Errorf("stats = %+v, want 4 retries and 1 DLQ write", st)
	}
	dlq := f.dlqRecords(t, 1)
	if len(dlq) != 1 {
		t.Fatalf("DLQ holds %d records, want 1", len(dlq))
	}
	h := headers(dlq[0])
	if h[HeaderErrorClass] != "processing" || h[HeaderErrorCode] != "processing_failed" || h[HeaderAttempts] != "5" ||
		h[HeaderOriginalOffset] != strconv.FormatInt(bad.Offset, 10) || string(dlq[0].Value) != transferJSON {
		t.Errorf("DLQ record: headers %v, value %q", h, dlq[0].Value)
	}
	// The error text never reaches the headers.
	for k, v := range h {
		if strings.Contains(v, "simulated") {
			t.Errorf("header %s carries the error text: %q", k, v)
		}
	}
	if off := f.committed(t, bad.Partition); off != 2 {
		t.Errorf("committed offset = %d, want 2", off)
	}
}

func TestDLQWriteFailureLeavesTheOffsetUncommitted(t *testing.T) {
	f := newFixtureWithoutDLQ(t) // the DLQ topic does not exist yet: every DLQ write fails
	r := f.produce(t, walletID, []byte(`not json`))

	c := f.start(t, f.events)
	waitFor(t, "the DLQ write to be retried", func() bool { return c.Stats().Retries >= 2 })
	if off := f.committed(t, r.Partition); off != -1 {
		t.Errorf("committed offset while the DLQ write fails = %d, want none", off)
	}
	if err := c.Ready(t.Context()); err == nil {
		t.Error("Ready = nil while the DLQ write is failing, want an error")
	}
	if st := c.Stats(); st.DLQ != 0 {
		t.Errorf("DLQ writes = %d, want 0", st.DLQ)
	}

	// Once the DLQ write can succeed, the record is written once and its offset committed.
	f.createDLQ(t)
	waitFor(t, "the DLQ write to succeed", func() bool { return c.Stats().DLQ == 1 })
	waitFor(t, "the offset to be committed", func() bool { return f.committed(t, r.Partition) == 1 })
	if err := c.Ready(t.Context()); err != nil {
		t.Errorf("Ready after recovery = %v, want nil", err)
	}
	if dlq := f.dlqRecords(t, 1); len(dlq) != 1 {
		t.Errorf("DLQ holds %d records, want 1", len(dlq))
	}
}

func TestShutdownDuringBackoffCommitsNothingAndTheNextMemberGetsTheRecord(t *testing.T) {
	f := newFixture(t)
	r := f.produce(t, walletID, []byte(transferJSON))

	// An infrastructure error, retried with long waits (5 s base) so the test stops mid-backoff.
	s := &failingStore{Store: f.events, eventID: transferEventID, err: fmt.Errorf("record: %w", context.DeadlineExceeded)}
	first := f.start(t, s, func(c *Config) { c.RetryBase, c.RetryMax = 5*time.Second, 30*time.Second })
	waitFor(t, "the first failed attempt", func() bool { return s.calls.Load() >= 1 && first.Stats().Retries >= 1 })
	if err := first.Ready(t.Context()); err == nil {
		t.Error("Ready = nil while retrying an infrastructure error, want an error")
	}

	began := time.Now()
	if err := first.stop(t); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if took := time.Since(began); took > 3*time.Second {
		t.Errorf("stopping during a backoff took %s, want it prompt", took)
	}
	if off := f.committed(t, r.Partition); off != -1 {
		t.Errorf("committed offset = %d, want none", off)
	}
	if st := first.Stats(); st.DLQ != 0 {
		t.Errorf("an infrastructure error reached the DLQ (%d writes)", st.DLQ)
	}

	// The next member of the group reads the same record and records it once.
	second := f.start(t, f.events)
	waitFor(t, "the record to be processed by the next member", func() bool { return second.Stats().Processed == 1 })
	if n := f.count(t, "processed_events"); n != 1 {
		t.Errorf("processed_events rows = %d, want 1", n)
	}
	waitFor(t, "the offset to be committed", func() bool { return f.committed(t, r.Partition) == 1 })
}
