package api

import (
	"cmp"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"

	"github.com/fatah-illah/wallet-risk-service/internal/httpserver"
	"github.com/fatah-illah/wallet-risk-service/internal/store"
	"github.com/fatah-illah/wallet-risk-service/internal/testsupport"
)

// TestPaginationThroughPostgres walks every page of several queries against real rows, many of
// them sharing an occurred_at, and checks that the pages together are exactly the matching
// alerts in (occurred_at, id) descending order: no overlap, no gap.
func TestPaginationThroughPostgres(t *testing.T) {
	if testing.Short() {
		t.Skip("needs Docker")
	}
	pg, err := testsupport.StartPostgres(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(pg.Container) })
	log := slog.New(slog.NewJSONHandler(io.Discard, nil))
	pool, err := store.Open(t.Context(), pg.NewDatabase(t), log)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	// 60 alerts over 3 wallets and 3 rules, at only 4 distinct times: most share an occurred_at
	// with others, so the id decides their order.
	wallets := []string{"01a1f3e0-0000-7000-8000-000000000001", "01a1f3e0-0000-7000-8000-000000000002", "01a1f3e0-0000-7000-8000-000000000003"}
	ruleNames := []string{"LARGE_TRANSFER", "VELOCITY", "TOPUP_THEN_DRAIN"}
	base := time.Date(2026, 12, 2, 8, 0, 0, 0, time.UTC)
	times := []time.Time{base, base.Add(time.Minute), base.Add(time.Minute + time.Microsecond), base.Add(time.Hour)}
	type row struct {
		id, wallet, rule string
		at               time.Time
	}
	var all []row
	for i := range 60 {
		r := row{wallet: wallets[i%3], rule: ruleNames[(i/3)%3], at: times[(i*7)%4]}
		eventID := fmt.Sprintf("01a25000-0000-7000-8000-%012d", i)
		if _, err := pool.Exec(t.Context(), `INSERT INTO processed_events (event_id, event_type) VALUES ($1, 'TransferCompleted')`, eventID); err != nil {
			t.Fatal(err)
		}
		if err := pool.QueryRow(t.Context(),
			`INSERT INTO alerts (rule, wallet_id, event_id, amount, details, occurred_at) VALUES ($1, $2, $3, 1, '{}', $4) RETURNING id::text`,
			r.rule, r.wallet, eventID, r.at).Scan(&r.id); err != nil {
			t.Fatal(err)
		}
		all = append(all, r)
	}
	// The expected order: newest first, then the higher id (lower-case hex sorts as the bytes do).
	slices.SortFunc(all, func(a, b row) int {
		return cmp.Or(b.at.Compare(a.at), cmp.Compare(b.id, a.id))
	})

	h := httpserver.NewHandler(log, httpserver.Options{Routes: Routes(store.NewAlerts(pool), log)})
	tests := []struct {
		name   string
		query  url.Values
		filter func(row) bool
	}{
		{"everything", url.Values{}, func(row) bool { return true }},
		{"one wallet", url.Values{"walletId": {wallets[1]}}, func(r row) bool { return r.wallet == wallets[1] }},
		{"one rule", url.Values{"rule": {"VELOCITY"}}, func(r row) bool { return r.rule == "VELOCITY" }},
		{
			// from inclusive, to exclusive: the base.Add(time.Minute) rows only.
			"time range",
			url.Values{"from": {base.Add(time.Minute).Format(time.RFC3339Nano)}, "to": {base.Add(time.Minute + time.Microsecond).Format(time.RFC3339Nano)}},
			func(r row) bool { return r.at.Equal(base.Add(time.Minute)) },
		},
		{
			"wallet, rule and range",
			url.Values{"walletId": {wallets[0]}, "rule": {"LARGE_TRANSFER"}, "from": {base.Add(time.Minute).Format(time.RFC3339Nano)}},
			func(r row) bool {
				return r.wallet == wallets[0] && r.rule == "LARGE_TRANSFER" && !r.at.Before(base.Add(time.Minute))
			},
		},
	}
	for _, tt := range tests {
		var want []string
		for _, r := range all {
			if tt.filter(r) {
				want = append(want, r.id)
			}
		}
		if len(want) < 3 {
			t.Fatalf("%s: only %d matching rows; the test data does not exercise paging", tt.name, len(want))
		}
		for _, limit := range []int{1, 4, 7, 100} {
			t.Run(fmt.Sprintf("%s/limit %d", tt.name, limit), func(t *testing.T) {
				got := walk(t, h, tt.query, limit, len(want))
				if !slices.Equal(got, want) {
					t.Errorf("walked %d ids, want %d in order\n got %v\nwant %v", len(got), len(want), got, want)
				}
			})
		}
	}
}

// walk requests pages until nextCursor is null and returns the ids in order. It fails the test
// if a page has the wrong size or if it takes more pages than the data can fill.
func walk(t *testing.T, h http.Handler, query url.Values, limit, total int) []string {
	t.Helper()
	var ids []string
	cursor := ""
	for page := 1; ; page++ {
		if page > total+2 {
			t.Fatalf("still paging after %d pages for %d rows: the cursor does not advance", page-1, total)
		}
		q := url.Values{}
		for k, v := range query {
			q[k] = v
		}
		q.Set("limit", fmt.Sprint(limit))
		if cursor != "" {
			q.Set("cursor", cursor)
		}
		rec := get(t, h, "/api/v1/alerts?"+q.Encode())
		if rec.Code != http.StatusOK {
			t.Fatalf("page %d: %d %s", page, rec.Code, rec.Body)
		}
		var p struct {
			Items      []struct{ ID string } `json:"items"`
			NextCursor *string               `json:"nextCursor"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &p); err != nil {
			t.Fatal(err)
		}
		for _, it := range p.Items {
			ids = append(ids, it.ID)
		}
		if p.NextCursor == nil {
			return ids
		}
		if len(p.Items) != limit {
			t.Fatalf("page %d has %d items and a next cursor, want %d", page, len(p.Items), limit)
		}
		cursor = *p.NextCursor
	}
}
