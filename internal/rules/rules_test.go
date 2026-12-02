package rules

import (
	"fmt"
	"math"
	"math/rand/v2"
	"reflect"
	"testing"
	"time"

	"github.com/fatah-illah/wallet-risk-service/internal/event"
)

const wallet = "01a1f3e0-5a2c-7d41-8b6e-3c9f0a7d2e55"

// base is the time every test offset is relative to.
var base = time.Date(2026, 12, 2, 8, 0, 0, 0, time.UTC)

// at is base plus a duration, e.g. at(10*time.Minute).
func at(d time.Duration) time.Time { return base.Add(d) }

// id is a valid-looking event id; ids sort in n order.
func id(n int) string { return fmt.Sprintf("01a20000-0000-7000-8000-%012d", n) }

func transferEvent(n int, t time.Time, amount int64) event.Event {
	return event.Event{
		ID: id(n), Type: event.TypeTransferCompleted, OccurredAt: t, WalletID: wallet,
		Transfer: &event.Transfer{
			TransferID: fmt.Sprintf("01a30000-0000-7000-8000-%012d", n), FromWalletID: wallet,
			ToWalletID: "01a20b7c-93d1-7e08-9f24-58a1c6e0b3d7", Amount: amount,
		},
	}
}

func topUpEvent(n int, t time.Time, amount int64) event.Event {
	return event.Event{
		ID: id(n), Type: event.TypeTopUpCompleted, OccurredAt: t, WalletID: wallet,
		TopUp: &event.TopUp{TopUpID: fmt.Sprintf("01a40000-0000-7000-8000-%012d", n), WalletID: wallet, Amount: amount},
	}
}

func out(n int, t time.Time, amount int64) Activity {
	return Activity{EventID: id(n), Kind: KindTransferOut, Amount: amount, OccurredAt: t}
}

func in(n int, t time.Time, amount int64) Activity {
	return Activity{EventID: id(n), Kind: KindTopUp, Amount: amount, OccurredAt: t}
}

// rulesOf returns the rule names of the candidates.
func rulesOf(cs []Candidate) []string {
	var out []string
	for _, c := range cs {
		out = append(out, c.Rule)
	}
	return out
}

func TestLargeTransfer(t *testing.T) {
	cfg := DefaultConfig()
	tests := []struct {
		name string
		ev   event.Event
		want bool
	}{
		{"exactly the threshold", transferEvent(1, base, 10_000_000), true},
		{"just below", transferEvent(1, base, 9_999_999), false},
		{"far above (ledger cap)", transferEvent(1, base, 50_000_000), true},
		{"a large top-up is not a transfer", topUpEvent(1, base, 50_000_000), false},
		{"unknown type", event.Event{ID: id(1), Type: "WalletFrozen", OccurredAt: base, WalletID: wallet}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := CheckLargeTransfer(tt.ev, nil, nil, cfg)
			if (len(got) == 1) != tt.want || len(got) > 1 {
				t.Fatalf("got %d candidates, want alert=%t", len(got), tt.want)
			}
			if !tt.want {
				return
			}
			want := Candidate{Rule: LargeTransfer, Amount: tt.ev.Transfer.Amount, Details: LargeTransferDetails{
				TransferID: tt.ev.Transfer.TransferID, ToWalletID: tt.ev.Transfer.ToWalletID,
				TransferAmount: tt.ev.Transfer.Amount, MinAmount: 10_000_000,
			}}
			if !reflect.DeepEqual(got[0], want) {
				t.Errorf("got %+v, want %+v", got[0], want)
			}
		})
	}

	t.Run("one alert per matching transfer, no repeat limit", func(t *testing.T) {
		recent := []PastAlert{{Rule: LargeTransfer, OccurredAt: base}}
		if got := CheckLargeTransfer(transferEvent(2, at(time.Second), 10_000_000), nil, recent, cfg); len(got) != 1 {
			t.Errorf("got %d candidates, want 1", len(got))
		}
	})
}

func TestVelocity(t *testing.T) {
	cfg := DefaultConfig() // 5 transfers within 10 minutes
	const w = 10 * time.Minute
	ms := time.Millisecond

	tests := []struct {
		name    string
		ev      event.Event
		history []Activity
		recent  []PastAlert
		// wantIDs are the transfer event ids the alert lists; nil means no alert.
		wantIDs []int
	}{
		{
			name:    "5th transfer, first exactly at the window's start",
			ev:      transferEvent(5, at(w), 1),
			history: []Activity{out(1, base, 1), out(2, at(time.Minute), 1), out(3, at(2*time.Minute), 1), out(4, at(3*time.Minute), 1)},
			wantIDs: []int{1, 2, 3, 4, 5},
		},
		{
			name:    "first 1 ms before the window's start: only 4 in any 10 minutes",
			ev:      transferEvent(5, at(w+ms), 1),
			history: []Activity{out(1, base, 1), out(2, at(time.Minute), 1), out(3, at(2*time.Minute), 1), out(4, at(3*time.Minute), 1)},
		},
		{
			name:    "just below the count: 4 transfers",
			ev:      transferEvent(4, at(3*time.Minute), 1),
			history: []Activity{out(1, base, 1), out(2, at(time.Minute), 1), out(3, at(2*time.Minute), 1)},
		},
		{
			name: "top-ups do not count",
			ev:   transferEvent(5, at(4*time.Minute), 1),
			history: []Activity{
				out(1, base, 1), out(2, at(time.Minute), 1), out(3, at(2*time.Minute), 1),
				in(4, at(3*time.Minute), 1), in(6, at(3*time.Minute), 1),
			},
		},
		{
			name: "out of order: the late event is the earliest of the burst",
			ev:   transferEvent(9, base, 1),
			history: []Activity{
				out(1, at(time.Minute), 1), out(2, at(2*time.Minute), 1), out(3, at(3*time.Minute), 1), out(4, at(w), 1),
			},
			wantIDs: []int{9, 1, 2, 3, 4},
		},
		{
			name: "out of order: last edge exactly at first + window, after the event",
			ev:   transferEvent(9, at(time.Minute), 1),
			history: []Activity{
				out(1, base, 1), out(2, at(5*time.Minute), 1), out(3, at(6*time.Minute), 1), out(4, at(w), 1),
				out(5, at(w+ms), 1), // outside [base, base+w]
			},
			wantIDs: []int{1, 9, 2, 3, 4},
		},
		{
			name: "same occurredAt: ordered by eventId",
			ev:   transferEvent(3, base, 1),
			history: []Activity{
				out(5, base, 1), out(1, base, 1), out(4, base, 1), out(2, base, 1),
			},
			wantIDs: []int{1, 2, 3, 4, 5},
		},
		{
			name: "a redelivered event in the history counts once",
			ev:   transferEvent(4, at(3*time.Minute), 1),
			history: []Activity{
				out(1, base, 1), out(2, at(time.Minute), 1), out(3, at(2*time.Minute), 1), out(4, at(3*time.Minute), 1),
			},
		},
		{
			name:    "a top-up event never raises VELOCITY",
			ev:      topUpEvent(5, at(4*time.Minute), 1),
			history: []Activity{out(1, base, 1), out(2, at(time.Minute), 1), out(3, at(2*time.Minute), 1), out(4, at(3*time.Minute), 1)},
		},
		{
			name:    "suppressed: an earlier VELOCITY alert exactly one window before",
			ev:      transferEvent(5, at(w), 1),
			history: []Activity{out(1, base, 1), out(2, at(time.Minute), 1), out(3, at(2*time.Minute), 1), out(4, at(3*time.Minute), 1)},
			recent:  []PastAlert{{Rule: Velocity, OccurredAt: base}},
		},
		{
			name:    "not suppressed: the earlier alert is 1 ms more than a window before",
			ev:      transferEvent(5, at(w), 1),
			history: []Activity{out(1, base, 1), out(2, at(time.Minute), 1), out(3, at(2*time.Minute), 1), out(4, at(3*time.Minute), 1)},
			recent:  []PastAlert{{Rule: Velocity, OccurredAt: base.Add(-ms)}},
			wantIDs: []int{1, 2, 3, 4, 5},
		},
		{
			name:    "suppressed by a later alert (out of order)",
			ev:      transferEvent(5, at(w), 1),
			history: []Activity{out(1, base, 1), out(2, at(time.Minute), 1), out(3, at(2*time.Minute), 1), out(4, at(3*time.Minute), 1)},
			recent:  []PastAlert{{Rule: Velocity, OccurredAt: at(2 * w)}},
		},
		{
			name:    "other rules' alerts do not suppress",
			ev:      transferEvent(5, at(w), 1),
			history: []Activity{out(1, base, 1), out(2, at(time.Minute), 1), out(3, at(2*time.Minute), 1), out(4, at(3*time.Minute), 1)},
			recent:  []PastAlert{{Rule: LargeTransfer, OccurredAt: at(w)}, {Rule: TopUpThenDrain, OccurredAt: at(w)}},
			wantIDs: []int{1, 2, 3, 4, 5},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := CheckVelocity(tt.ev, tt.history, tt.recent, cfg)
			if tt.wantIDs == nil {
				if len(got) != 0 {
					t.Fatalf("got %+v, want no alert", got)
				}
				return
			}
			if len(got) != 1 {
				t.Fatalf("got %d candidates, want 1", len(got))
			}
			var wantIDs []string
			for _, n := range tt.wantIDs {
				wantIDs = append(wantIDs, id(n))
			}
			want := Candidate{Rule: Velocity, Amount: 1, Details: VelocityDetails{
				Count: len(wantIDs), MinTransfers: 5, WindowSeconds: 600, TransferEventIDs: wantIDs,
			}}
			if !reflect.DeepEqual(got[0], want) {
				t.Errorf("got  %+v\nwant %+v", got[0], want)
			}
		})
	}
}

// replay feeds events to Evaluate one by one, as the consumer does: each sees the earlier events
// as history and the alerts raised so far. It returns the alerts raised, as "RULE@eventN".
func replay(t *testing.T, events []event.Event, cfg Config) []string {
	t.Helper()
	var history []Activity
	var recent []PastAlert
	var raised []string
	for _, ev := range events {
		for _, c := range Evaluate(ev, history, recent, cfg) {
			recent = append(recent, PastAlert{Rule: c.Rule, OccurredAt: ev.OccurredAt})
			raised = append(raised, c.Rule+"@"+ev.ID)
		}
		a, ok := ActivityOf(ev)
		if !ok {
			t.Fatal("unknown event in replay")
		}
		history = append(history, a)
	}
	return raised
}

func TestVelocityBurstRaisesOneAlert(t *testing.T) {
	cfg := DefaultConfig()
	var burst []event.Event
	for i := 1; i <= 20; i++ {
		burst = append(burst, transferEvent(i, at(time.Duration(i)*time.Second), 100_000))
	}

	if got, want := replay(t, burst, cfg), []string{Velocity + "@" + id(5)}; !reflect.DeepEqual(got, want) {
		t.Errorf("in order: alerts = %v, want %v", got, want)
	}

	// The same burst delivered in a shuffled order still raises exactly one VELOCITY alert.
	for seed := uint64(1); seed <= 20; seed++ {
		shuffled := append([]event.Event(nil), burst...)
		// A seeded generator on purpose: each shuffle is reproducible.
		rand.New(rand.NewPCG(seed, seed)).Shuffle( //nolint:gosec // G404: test data, not security
			len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
		if got := replay(t, shuffled, cfg); len(got) != 1 {
			t.Errorf("shuffle %d: alerts = %v, want exactly one", seed, got)
		}
	}

	// A second burst more than a window after the first alert raises a second alert.
	later := at(time.Hour)
	for i := 21; i <= 25; i++ {
		burst = append(burst, transferEvent(i, later.Add(time.Duration(i)*time.Second), 100_000))
	}
	if got := replay(t, burst, cfg); len(got) != 2 {
		t.Errorf("two bursts an hour apart: alerts = %v, want two", got)
	}
}

func TestTopUpThenDrain(t *testing.T) {
	cfg := DefaultConfig() // 80% within 15 minutes
	const w = 15 * time.Minute
	ms := time.Millisecond

	tests := []struct {
		name    string
		ev      event.Event
		history []Activity
		recent  []PastAlert
		// want is the expected details; nil means no alert.
		want *TopUpThenDrainDetails
	}{
		{
			name:    "exactly 80% in two transfers",
			ev:      transferEvent(3, at(10*time.Minute), 300_000),
			history: []Activity{in(1, base, 1_000_000), out(2, at(time.Minute), 500_000)},
			want:    &TopUpThenDrainDetails{TopUpEventID: id(1), TopUpAmount: 1_000_000, DrainedAmount: 800_000, TransferCount: 2, TransferEventIDs: []string{id(2), id(3)}},
		},
		{
			name:    "just below: 1 rupiah short of 80%",
			ev:      transferEvent(3, at(10*time.Minute), 299_999),
			history: []Activity{in(1, base, 1_000_000), out(2, at(time.Minute), 500_000)},
		},
		{
			name:    "80% of an amount not divisible by 5: integer math, no rounding",
			ev:      transferEvent(2, at(time.Minute), 7),
			history: []Activity{in(1, base, 9)}, // 80% of 9 is 7.2: 7 is short
		},
		{
			name:    "transfer at the top-up's own instant counts",
			ev:      transferEvent(2, base, 800_000),
			history: []Activity{in(1, base, 1_000_000)},
			want:    &TopUpThenDrainDetails{TopUpEventID: id(1), TopUpAmount: 1_000_000, DrainedAmount: 800_000, TransferCount: 1, TransferEventIDs: []string{id(2)}},
		},
		{
			name:    "transfer exactly at the window's end counts",
			ev:      transferEvent(2, at(w), 800_000),
			history: []Activity{in(1, base, 1_000_000)},
			want:    &TopUpThenDrainDetails{TopUpEventID: id(1), TopUpAmount: 1_000_000, DrainedAmount: 800_000, TransferCount: 1, TransferEventIDs: []string{id(2)}},
		},
		{
			name:    "transfer 1 ms after the window's end does not count",
			ev:      transferEvent(2, at(w+ms), 800_000),
			history: []Activity{in(1, base, 1_000_000)},
		},
		{
			name:    "transfer 1 ms before the top-up does not count",
			ev:      transferEvent(2, base.Add(-ms), 800_000),
			history: []Activity{in(1, base, 1_000_000)},
		},
		{
			name:    "out of order: the top-up arrives after its transfers",
			ev:      topUpEvent(1, base, 1_000_000),
			history: []Activity{out(2, at(time.Minute), 400_000), out(3, at(2*time.Minute), 400_000), out(4, base.Add(-ms), 900_000)},
			want:    &TopUpThenDrainDetails{TopUpEventID: id(1), TopUpAmount: 1_000_000, DrainedAmount: 800_000, TransferCount: 2, TransferEventIDs: []string{id(2), id(3)}},
		},
		{
			name:    "out of order: a late transfer inside the window completes the drain",
			ev:      transferEvent(3, at(time.Minute), 400_000),
			history: []Activity{in(1, base, 1_000_000), out(2, at(5*time.Minute), 400_000)},
			want:    &TopUpThenDrainDetails{TopUpEventID: id(1), TopUpAmount: 1_000_000, DrainedAmount: 800_000, TransferCount: 2, TransferEventIDs: []string{id(3), id(2)}},
		},
		{
			name: "a later transfer in another top-up's window is not counted for this one",
			ev:   transferEvent(3, at(w), 500_000),
			history: []Activity{
				in(1, base, 1_000_000), out(2, at(time.Minute), 200_000),
				out(4, at(w+time.Minute), 900_000), // after top-up 1's window
			},
		},
		{
			name: "earliest qualifying top-up is reported",
			ev:   transferEvent(3, at(2*time.Minute), 900_000),
			history: []Activity{
				in(1, base, 1_000_000), in(2, at(time.Minute), 1_000_000),
			},
			want: &TopUpThenDrainDetails{TopUpEventID: id(1), TopUpAmount: 1_000_000, DrainedAmount: 900_000, TransferCount: 1, TransferEventIDs: []string{id(3)}},
		},
		{
			name:    "a top-up with no transfers",
			ev:      topUpEvent(1, base, 1_000_000),
			history: []Activity{out(2, base.Add(-time.Minute), 900_000)},
		},
		{
			name:    "suppressed: an earlier drain alert exactly one window before",
			ev:      transferEvent(2, at(w), 800_000),
			history: []Activity{in(1, base, 1_000_000)},
			recent:  []PastAlert{{Rule: TopUpThenDrain, OccurredAt: base}},
		},
		{
			name:    "not suppressed: the earlier alert is 1 ms more than a window before",
			ev:      transferEvent(2, at(w), 800_000),
			history: []Activity{in(1, base, 1_000_000)},
			recent:  []PastAlert{{Rule: TopUpThenDrain, OccurredAt: base.Add(-ms)}},
			want:    &TopUpThenDrainDetails{TopUpEventID: id(1), TopUpAmount: 1_000_000, DrainedAmount: 800_000, TransferCount: 1, TransferEventIDs: []string{id(2)}},
		},
		{
			name:    "amounts near the int64 limit: no overflow",
			ev:      transferEvent(3, at(time.Minute), math.MaxInt64),
			history: []Activity{in(1, base, math.MaxInt64), out(2, base, math.MaxInt64)},
			want:    &TopUpThenDrainDetails{TopUpEventID: id(1), TopUpAmount: math.MaxInt64, DrainedAmount: 2 * math.MaxInt64, TransferCount: 2, TransferEventIDs: []string{id(2), id(3)}},
		},
		{
			name:    "near the int64 limit, just below 80%",
			ev:      transferEvent(2, at(time.Minute), math.MaxInt64/5*4-1),
			history: []Activity{in(1, base, math.MaxInt64/5*5)},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := CheckTopUpThenDrain(tt.ev, tt.history, tt.recent, cfg)
			if tt.want == nil {
				if len(got) != 0 {
					t.Fatalf("got %+v, want no alert", got)
				}
				return
			}
			if len(got) != 1 {
				t.Fatalf("got %d candidates, want 1", len(got))
			}
			want := *tt.want
			want.Percent, want.WindowSeconds = 80, 900
			cur, _ := ActivityOf(tt.ev)
			if !reflect.DeepEqual(got[0], Candidate{Rule: TopUpThenDrain, Amount: cur.Amount, Details: want}) {
				t.Errorf("got  %+v\nwant %+v", got[0].Details, want)
			}
		})
	}
}

func TestEvaluateRunsEveryRuleAndIsDeterministic(t *testing.T) {
	cfg := DefaultConfig()
	history := []Activity{
		in(1, base, 12_000_000), out(2, at(time.Minute), 1), out(3, at(2*time.Minute), 1), out(4, at(3*time.Minute), 1),
		out(5, at(4*time.Minute), 1),
	}
	ev := transferEvent(6, at(5*time.Minute), 10_000_000)

	got := Evaluate(ev, history, nil, cfg)
	if want := []string{LargeTransfer, Velocity, TopUpThenDrain}; !reflect.DeepEqual(rulesOf(got), want) {
		t.Fatalf("rules = %v, want %v", rulesOf(got), want)
	}
	// The history's order does not matter.
	reversed := append([]Activity(nil), history...)
	for i, j := 0, len(reversed)-1; i < j; i, j = i+1, j-1 {
		reversed[i], reversed[j] = reversed[j], reversed[i]
	}
	if again := Evaluate(ev, reversed, nil, cfg); !reflect.DeepEqual(got, again) {
		t.Errorf("result depends on history order:\n%+v\n%+v", got, again)
	}
	// The input is not modified.
	if history[0].EventID != id(1) || history[4].EventID != id(5) {
		t.Error("Evaluate reordered the caller's history")
	}

	if got := Evaluate(event.Event{ID: id(9), Type: "WalletFrozen", OccurredAt: base, WalletID: wallet}, history, nil, cfg); got != nil {
		t.Errorf("unknown type raised %v", rulesOf(got))
	}
}

func TestDetailsListAtMost50IDs(t *testing.T) {
	cfg := DefaultConfig()
	var history []Activity
	for i := 1; i <= 80; i++ {
		history = append(history, out(i, at(time.Duration(i)*time.Second), 1))
	}
	got := CheckVelocity(transferEvent(81, at(81*time.Second), 1), history, nil, cfg)
	if len(got) != 1 {
		t.Fatalf("got %d candidates, want 1", len(got))
	}
	d, ok := got[0].Details.(VelocityDetails)
	if !ok {
		t.Fatalf("details are %T", got[0].Details)
	}
	if d.Count != 81 || len(d.TransferEventIDs) != 50 {
		t.Errorf("count = %d with %d ids, want 81 with 50", d.Count, len(d.TransferEventIDs))
	}
}
