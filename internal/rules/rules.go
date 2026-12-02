// Package rules decides which alerts an event raises. Every rule is a pure function of the event,
// the wallet's history, the wallet's recent alerts and the thresholds: no I/O, no clock, no
// randomness. All time comes from occurredAt (event time), so replaying the same input always
// gives the same alerts.
package rules

import (
	"cmp"
	"math"
	"math/bits"
	"slices"
	"time"

	"github.com/fatah-illah/wallet-risk-service/internal/event"
)

// Rule names, as stored in alerts.rule.
const (
	LargeTransfer  = "LARGE_TRANSFER"
	Velocity       = "VELOCITY"
	TopUpThenDrain = "TOPUP_THEN_DRAIN"
)

// Kind is the kind of a wallet_activity row.
type Kind string

// Activity kinds, as stored in wallet_activity.kind.
const (
	KindTopUp       Kind = "TOPUP"
	KindTransferOut Kind = "TRANSFER_OUT"
)

// maxListedIDs caps the event ids listed in an alert's details, so details stay small however
// many transfers a window holds. The details still carry the full count.
const maxListedIDs = 50

// Activity is one top-up or outgoing transfer of the wallet.
type Activity struct {
	EventID    string
	Kind       Kind
	Amount     int64
	OccurredAt time.Time
}

// PastAlert is an alert already raised for the wallet.
type PastAlert struct {
	Rule       string
	OccurredAt time.Time
}

// Config holds the thresholds. config.Load validates them; see DefaultConfig for the defaults.
type Config struct {
	// LARGE_TRANSFER: a transfer of at least this many rupiah.
	LargeTransferMinAmount int64
	// VELOCITY: at least this many outgoing transfers within VelocityWindow.
	VelocityMinTransfers int
	VelocityWindow       time.Duration
	// TOPUP_THEN_DRAIN: outgoing transfers within DrainWindow after a top-up adding up to at
	// least DrainPercent percent of it.
	DrainPercent int64
	DrainWindow  time.Duration
}

// DefaultConfig returns the thresholds of docs/PLAN.md.
func DefaultConfig() Config {
	return Config{
		LargeTransferMinAmount: 10_000_000,
		VelocityMinTransfers:   5,
		VelocityWindow:         10 * time.Minute,
		DrainPercent:           80,
		DrainWindow:            15 * time.Minute,
	}
}

// LongestWindow is the widest window any rule looks at. History and recent alerts are loaded
// within this distance of the event, on both sides, because events can arrive out of order.
func (c Config) LongestWindow() time.Duration {
	return max(c.VelocityWindow, c.DrainWindow)
}

// Candidate is an alert to insert. EventID, WalletID and OccurredAt come from the event.
type Candidate struct {
	Rule string
	// Amount is the amount of the event that raised the alert.
	Amount int64
	// Details holds ids and numbers only; it is stored as alerts.details (jsonb).
	Details any
}

// LargeTransferDetails is the details of a LARGE_TRANSFER alert.
type LargeTransferDetails struct {
	// TransferID is the ledger's transfer id; the alert's event_id is the event's id.
	TransferID     string `json:"transferId"`
	ToWalletID     string `json:"toWalletId"`
	TransferAmount int64  `json:"transferAmount"`
	MinAmount      int64  `json:"minAmount"`
}

// VelocityDetails is the details of a VELOCITY alert.
type VelocityDetails struct {
	// Count is the number of outgoing transfers in the reported window [start, start+window].
	Count         int   `json:"count"`
	MinTransfers  int   `json:"minTransfers"`
	WindowSeconds int64 `json:"windowSeconds"`
	// TransferEventIDs are the transfers in the window in (occurredAt, eventId) order, at most 50.
	TransferEventIDs []string `json:"transferEventIds"`
}

// TopUpThenDrainDetails is the details of a TOPUP_THEN_DRAIN alert.
type TopUpThenDrainDetails struct {
	TopUpEventID  string `json:"topUpEventId"`
	TopUpAmount   int64  `json:"topUpAmount"`
	DrainedAmount uint64 `json:"drainedAmount"`
	Percent       int64  `json:"percent"`
	WindowSeconds int64  `json:"windowSeconds"`
	TransferCount int    `json:"transferCount"`
	// TransferEventIDs are the transfers counted, in (occurredAt, eventId) order, at most 50.
	TransferEventIDs []string `json:"transferEventIds"`
}

// Rule is the shape every rule has. A rule returns at most one candidate.
type Rule func(ev event.Event, history []Activity, recent []PastAlert, cfg Config) []Candidate

// All is every rule, in the order their alerts are inserted.
var All = []Rule{CheckLargeTransfer, CheckVelocity, CheckTopUpThenDrain}

// Evaluate runs every rule and returns their candidates.
func Evaluate(ev event.Event, history []Activity, recent []PastAlert, cfg Config) []Candidate {
	var out []Candidate
	for _, rule := range All {
		out = append(out, rule(ev, history, recent, cfg)...)
	}
	return out
}

// ActivityOf returns the wallet_activity row of a known event: a top-up of the topped-up wallet
// or an outgoing transfer of the source wallet (both are the event's walletId). It returns false
// for an unknown event type.
func ActivityOf(ev event.Event) (Activity, bool) {
	switch {
	case ev.TopUp != nil:
		return Activity{EventID: ev.ID, Kind: KindTopUp, Amount: ev.TopUp.Amount, OccurredAt: ev.OccurredAt}, true
	case ev.Transfer != nil:
		return Activity{EventID: ev.ID, Kind: KindTransferOut, Amount: ev.Transfer.Amount, OccurredAt: ev.OccurredAt}, true
	}
	return Activity{}, false
}

// CheckLargeTransfer raises LARGE_TRANSFER for every transfer of at least LargeTransferMinAmount.
// There is no repeat limit: each large transfer is an alert of its own.
func CheckLargeTransfer(ev event.Event, _ []Activity, _ []PastAlert, cfg Config) []Candidate {
	t := ev.Transfer
	if t == nil || t.Amount < cfg.LargeTransferMinAmount {
		return nil
	}
	return []Candidate{{
		Rule:   LargeTransfer,
		Amount: t.Amount,
		Details: LargeTransferDetails{
			TransferID:     t.TransferID,
			ToWalletID:     t.ToWalletID,
			TransferAmount: t.Amount,
			MinAmount:      cfg.LargeTransferMinAmount,
		},
	}}
}

// CheckVelocity raises VELOCITY when some window [s, s + VelocityWindow] (both ends inclusive)
// holds the current transfer and at least VelocityMinTransfers outgoing transfers in all. The
// window may extend after the current event, so a late event that completes a burst is caught.
// The earliest such window is reported; s is always a transfer's occurredAt.
func CheckVelocity(ev event.Event, history []Activity, recent []PastAlert, cfg Config) []Candidate {
	cur, ok := ActivityOf(ev)
	if !ok || cur.Kind != KindTransferOut || suppressed(recent, Velocity, cur.OccurredAt, cfg.VelocityWindow) {
		return nil
	}
	transfers := withCurrent(history, cur, KindTransferOut)

	for _, start := range transfers {
		// The window must hold the current transfer: start in [cur - window, cur].
		if start.OccurredAt.Before(cur.OccurredAt.Add(-cfg.VelocityWindow)) {
			continue
		}
		if start.OccurredAt.After(cur.OccurredAt) {
			break
		}
		inWindow := between(transfers, start.OccurredAt, start.OccurredAt.Add(cfg.VelocityWindow))
		if len(inWindow) < cfg.VelocityMinTransfers {
			continue
		}
		return []Candidate{{
			Rule:   Velocity,
			Amount: cur.Amount,
			Details: VelocityDetails{
				Count:            len(inWindow),
				MinTransfers:     cfg.VelocityMinTransfers,
				WindowSeconds:    int64(cfg.VelocityWindow / time.Second),
				TransferEventIDs: ids(inWindow),
			},
		}}
	}
	return nil
}

// CheckTopUpThenDrain raises TOPUP_THEN_DRAIN when the outgoing transfers in [topUp, topUp +
// DrainWindow] (both ends inclusive; a transfer at the top-up's own instant counts) add up to at
// least DrainPercent percent of the top-up. It is checked for every top-up the current event
// belongs to: the current top-up itself (it may arrive after its transfers), or each top-up whose
// window holds the current transfer. The earliest qualifying top-up is reported.
func CheckTopUpThenDrain(ev event.Event, history []Activity, recent []PastAlert, cfg Config) []Candidate {
	cur, ok := ActivityOf(ev)
	if !ok || suppressed(recent, TopUpThenDrain, cur.OccurredAt, cfg.DrainWindow) {
		return nil
	}
	all := withCurrent(history, cur, "")

	for _, topUp := range all {
		if topUp.Kind != KindTopUp {
			continue
		}
		end := topUp.OccurredAt.Add(cfg.DrainWindow)
		if cur.Kind == KindTopUp && topUp.EventID != cur.EventID {
			continue
		}
		if cur.Kind == KindTransferOut && (cur.OccurredAt.Before(topUp.OccurredAt) || cur.OccurredAt.After(end)) {
			continue
		}

		var drained []Activity
		var sum uint64
		for _, a := range between(all, topUp.OccurredAt, end) {
			if a.Kind == KindTransferOut {
				drained = append(drained, a)
				sum = addSaturating(sum, a.Amount)
			}
		}
		// 100 * sum >= percent * topUp, in 128-bit integer math: no floats, no overflow.
		if len(drained) == 0 || !productAtLeast(100, sum, unsigned(cfg.DrainPercent), unsigned(topUp.Amount)) {
			continue
		}
		return []Candidate{{
			Rule:   TopUpThenDrain,
			Amount: cur.Amount,
			Details: TopUpThenDrainDetails{
				TopUpEventID:     topUp.EventID,
				TopUpAmount:      topUp.Amount,
				DrainedAmount:    sum,
				Percent:          cfg.DrainPercent,
				WindowSeconds:    int64(cfg.DrainWindow / time.Second),
				TransferCount:    len(drained),
				TransferEventIDs: ids(drained),
			},
		}}
	}
	return nil
}

// suppressed reports whether the wallet already has an alert of rule within window of t, on
// either side (both ends inclusive): at most one alert per wallet per rule per window.
func suppressed(recent []PastAlert, rule string, t time.Time, window time.Duration) bool {
	for _, a := range recent {
		if a.Rule == rule && !a.OccurredAt.Before(t.Add(-window)) && !a.OccurredAt.After(t.Add(window)) {
			return true
		}
	}
	return false
}

// withCurrent returns the history of the given kind ("" for all) plus the current activity,
// sorted by (occurredAt, eventId), so the result does not depend on arrival or load order. A
// history row with the current event's id is dropped: the current event counts once.
func withCurrent(history []Activity, cur Activity, kind Kind) []Activity {
	out := make([]Activity, 0, len(history)+1)
	for _, a := range history {
		if a.EventID != cur.EventID && (kind == "" || a.Kind == kind) {
			out = append(out, a)
		}
	}
	out = append(out, cur)
	slices.SortFunc(out, func(a, b Activity) int {
		return cmp.Or(a.OccurredAt.Compare(b.OccurredAt), cmp.Compare(a.EventID, b.EventID))
	})
	return out
}

// between returns the activities of sorted with from <= occurredAt <= to.
func between(sorted []Activity, from, to time.Time) []Activity {
	var out []Activity
	for _, a := range sorted {
		if !a.OccurredAt.Before(from) && !a.OccurredAt.After(to) {
			out = append(out, a)
		}
	}
	return out
}

func ids(as []Activity) []string {
	out := make([]string, 0, min(len(as), maxListedIDs))
	for _, a := range as[:min(len(as), maxListedIDs)] {
		out = append(out, a.EventID)
	}
	return out
}

// addSaturating adds a positive amount to sum, stopping at the uint64 maximum instead of wrapping.
func addSaturating(sum uint64, amount int64) uint64 {
	s, carry := bits.Add64(sum, unsigned(amount), 0)
	if carry != 0 {
		return math.MaxUint64
	}
	return s
}

// unsigned converts an amount (>= 1, event.Decode) or a percentage (1 to 100, config.Load). A
// negative value, which validation rules out, becomes 0 rather than a huge number.
func unsigned(n int64) uint64 {
	if n < 0 {
		return 0
	}
	return uint64(n)
}

// productAtLeast reports whether a*x >= b*y, computing both products in 128 bits.
func productAtLeast(a, x, b, y uint64) bool {
	xh, xl := bits.Mul64(a, x)
	yh, yl := bits.Mul64(b, y)
	return xh > yh || (xh == yh && xl >= yl)
}
