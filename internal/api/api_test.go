package api

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/fatah-illah/wallet-risk-service/internal/httpserver"
	"github.com/fatah-illah/wallet-risk-service/internal/store"
)

// fakeStore records the last query and returns canned alerts.
type fakeStore struct {
	last   *store.AlertQuery
	alerts []store.Alert
	err    error
}

func (f *fakeStore) List(_ context.Context, q store.AlertQuery) ([]store.Alert, error) {
	f.last = &q
	if f.err != nil {
		return nil, f.err
	}
	return f.alerts[:min(len(f.alerts), q.Limit)], nil
}

func (f *fakeStore) Get(_ context.Context, id string) (store.Alert, error) {
	if f.err != nil {
		return store.Alert{}, f.err
	}
	for _, a := range f.alerts {
		if a.ID == id {
			return a, nil
		}
	}
	return store.Alert{}, store.ErrNotFound
}

func handler(s Store) http.Handler {
	log := slog.New(slog.NewJSONHandler(io.Discard, nil))
	return httpserver.NewHandler(log, httpserver.Options{Routes: Routes(s, log)})
}

func get(t *testing.T, h http.Handler, target string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, target, nil))
	return rec
}

func alert(n int, at time.Time) store.Alert {
	return store.Alert{
		ID: idN(n), Rule: "LARGE_TRANSFER", WalletID: "01a1f3e0-5a2c-7d41-8b6e-3c9f0a7d2e55",
		EventID: "01a235d2-b14b-7b19-8d3a-c47e02f9165b", Amount: 12_500_000,
		Details:    json.RawMessage(`{"minAmount": 10000000, "transferId": "01a235d2-b132-7a64-b0c7-2e8f41d9a6c3"}`),
		OccurredAt: at, CreatedAt: at.Add(time.Second),
	}
}

func idN(n int) string { return fmt.Sprintf("01a30000-0000-7000-8000-%012d", n) }

var t0 = time.Date(2026, 12, 2, 8, 15, 30, 98_000_000, time.UTC)

func TestListPassesFiltersAndPagesWithACursor(t *testing.T) {
	s := &fakeStore{alerts: []store.Alert{alert(3, t0), alert(2, t0), alert(1, t0.Add(-time.Minute))}}
	rec := get(t, handler(s), "/api/v1/alerts?walletId=01A1F3E0-5A2C-7D41-8B6E-3C9F0A7D2E55&rule=VELOCITY"+
		"&from=2026-12-02T15:00:00%2B07:00&to=2026-12-03T00:00:00Z&limit=2&unknown=ignored")
	if rec.Code != http.StatusOK || rec.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("status %d %s: %s", rec.Code, rec.Header().Get("Content-Type"), rec.Body)
	}

	from, to := time.Date(2026, 12, 2, 8, 0, 0, 0, time.UTC), time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC)
	want := store.AlertQuery{WalletID: "01a1f3e0-5a2c-7d41-8b6e-3c9f0a7d2e55", Rule: "VELOCITY", From: &from, To: &to, Limit: 3}
	if !reflect.DeepEqual(*s.last, want) {
		t.Errorf("query = %+v, want %+v (one more than the limit)", *s.last, want)
	}

	var page struct {
		Items      []map[string]any `json:"items"`
		NextCursor *string          `json:"nextCursor"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 2 || page.NextCursor == nil {
		t.Fatalf("page = %d items, cursor %v; want 2 and a cursor", len(page.Items), page.NextCursor)
	}
	// camelCase fields matching the table, details as stored, times in UTC.
	first := page.Items[0]
	for _, k := range []string{"id", "rule", "walletId", "eventId", "amount", "details", "occurredAt", "createdAt"} {
		if _, ok := first[k]; !ok {
			t.Errorf("item has no %s: %v", k, first)
		}
	}
	if len(first) != 8 {
		t.Errorf("item has %d fields, want 8: %v", len(first), first)
	}
	if first["occurredAt"] != "2026-12-02T08:15:30.098Z" || first["amount"] != float64(12_500_000) {
		t.Errorf("occurredAt %v, amount %v", first["occurredAt"], first["amount"])
	}
	if d, ok := first["details"].(map[string]any); !ok || d["transferId"] != "01a235d2-b132-7a64-b0c7-2e8f41d9a6c3" {
		t.Errorf("details = %v", first["details"])
	}

	// The cursor marks the last item shown; the next request carries the filters again.
	rec = get(t, handler(s), "/api/v1/alerts?limit=2&cursor="+url.QueryEscape(*page.NextCursor))
	if rec.Code != http.StatusOK {
		t.Fatalf("next page: %d %s", rec.Code, rec.Body)
	}
	if s.last.After == nil || s.last.After.ID != idN(2) || !s.last.After.OccurredAt.Equal(t0) || s.last.WalletID != "" {
		t.Errorf("next query = %+v, want after alert 2 at %s and no filters", *s.last, t0)
	}
}

func TestListDefaultsAndLastPage(t *testing.T) {
	s := &fakeStore{alerts: []store.Alert{alert(1, t0)}}
	rec := get(t, handler(s), "/api/v1/alerts")
	if s.last.Limit != DefaultLimit+1 || s.last.WalletID != "" || s.last.From != nil || s.last.After != nil {
		t.Errorf("default query = %+v", *s.last)
	}
	if body := rec.Body.String(); !strings.Contains(body, `"nextCursor":null`) {
		t.Errorf("last page has a cursor: %s", body)
	}

	s.alerts = nil
	if body := get(t, handler(s), "/api/v1/alerts?limit=100").Body.String(); !strings.Contains(body, `"items":[]`) {
		t.Errorf("empty page = %s, want an empty items array", body)
	}
	if s.last.Limit != 101 {
		t.Errorf("limit 100 → query limit %d, want 101", s.last.Limit)
	}
}

type problem struct {
	Type, Title, Detail, Code, RequestID string
	Status                               int
	Errors                               []httpserver.FieldError
}

func decodeProblem(t *testing.T, rec *httptest.ResponseRecorder) problem {
	t.Helper()
	if ct := rec.Header().Get("Content-Type"); ct != "application/problem+json" {
		t.Errorf("Content-Type = %q, want application/problem+json", ct)
	}
	var p problem
	if err := json.Unmarshal(rec.Body.Bytes(), &p); err != nil {
		t.Fatalf("not a problem: %v: %s", err, rec.Body)
	}
	if p.RequestID == "" || p.RequestID != rec.Header().Get(httpserver.RequestIDHeader) || p.Status != rec.Code || p.Type != "about:blank" {
		t.Errorf("problem = %+v, header id %q", p, rec.Header().Get(httpserver.RequestIDHeader))
	}
	return p
}

func TestListRejectsBadParameters(t *testing.T) {
	// marker is part of every bad value: no response may echo it.
	const marker = "Zq9marker"
	cursor := func(raw string) string { return url.QueryEscape(base64.RawURLEncoding.EncodeToString([]byte(raw))) }

	tests := []struct {
		name   string
		query  string
		code   httpserver.Code
		fields []string
	}{
		{"limit 0", "limit=0", httpserver.CodeValidationFailed, []string{"limit"}},
		{"limit 101", "limit=101", httpserver.CodeValidationFailed, []string{"limit"}},
		{"limit not a number", "limit=" + marker, httpserver.CodeValidationFailed, []string{"limit"}},
		{"limit decimal", "limit=1.5", httpserver.CodeValidationFailed, []string{"limit"}},
		{"limit empty", "limit=", httpserver.CodeValidationFailed, []string{"limit"}},
		{"limit twice", "limit=1&limit=2", httpserver.CodeValidationFailed, []string{"limit"}},
		{"walletId not a UUID", "walletId=" + marker, httpserver.CodeValidationFailed, []string{"walletId"}},
		{"walletId with braces", "walletId={01a1f3e0-5a2c-7d41-8b6e-3c9f0a7d2e55}", httpserver.CodeValidationFailed, []string{"walletId"}},
		{"unknown rule", "rule=" + marker, httpserver.CodeValidationFailed, []string{"rule"}},
		{"rule in lower case", "rule=velocity", httpserver.CodeValidationFailed, []string{"rule"}},
		{"from not RFC 3339", "from=2026-12-02", httpserver.CodeValidationFailed, []string{"from"}},
		{"to garbage", "to=" + marker, httpserver.CodeValidationFailed, []string{"to"}},
		{"from equal to to", "from=2026-12-02T00:00:00Z&to=2026-12-02T07:00:00%2B07:00", httpserver.CodeValidationFailed, []string{"to"}},
		{"from after to", "from=2026-12-03T00:00:00Z&to=2026-12-02T00:00:00Z", httpserver.CodeValidationFailed, []string{"to"}},
		{"several, sorted by field", "rule=x&limit=0&walletId=y", httpserver.CodeValidationFailed, []string{"limit", "rule", "walletId"}},
		{"cursor not base64", "cursor=" + marker + "!!", httpserver.CodeMalformedRequest, nil},
		{"cursor wrong version", "cursor=" + cursor("v2:1764663330098000:"+idN(1)), httpserver.CodeMalformedRequest, nil},
		{"cursor time not a number", "cursor=" + cursor("v1:"+marker+":"+idN(1)), httpserver.CodeMalformedRequest, nil},
		{"cursor time overflows", "cursor=" + cursor("v1:99999999999999999999:"+idN(1)), httpserver.CodeMalformedRequest, nil},
		{"cursor time after year 9999", "cursor=" + cursor("v1:9223372036854775807:"+idN(1)), httpserver.CodeMalformedRequest, nil},
		{"cursor id not a UUID", "cursor=" + cursor("v1:1764663330098000:"+marker), httpserver.CodeMalformedRequest, nil},
		{"cursor with an extra part", "cursor=" + cursor("v1:1764663330098000:"+idN(1)+":x"), httpserver.CodeMalformedRequest, nil},
		{"cursor SQL", "cursor=" + cursor("v1:1:'; DROP TABLE alerts; --"), httpserver.CodeMalformedRequest, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := &fakeStore{}
			rec := get(t, handler(s), "/api/v1/alerts?"+tt.query)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400: %s", rec.Code, rec.Body)
			}
			p := decodeProblem(t, rec)
			if p.Code != string(tt.code) {
				t.Errorf("code = %s, want %s", p.Code, tt.code)
			}
			var fields []string
			for _, e := range p.Errors {
				fields = append(fields, e.Field)
			}
			if !reflect.DeepEqual(fields, tt.fields) {
				t.Errorf("fields = %v, want %v", fields, tt.fields)
			}
			if strings.Contains(rec.Body.String(), marker) || strings.Contains(rec.Body.String(), "DROP") {
				t.Errorf("response echoes the input: %s", rec.Body)
			}
			if s.last != nil {
				t.Error("the store was queried for a bad request")
			}
		})
	}
}

func TestGet(t *testing.T) {
	s := &fakeStore{alerts: []store.Alert{alert(1, t0)}}
	h := handler(s)

	rec := get(t, h, "/api/v1/alerts/"+idN(1))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"id":"`+idN(1)+`"`) {
		t.Errorf("GET existing = %d %s", rec.Code, rec.Body)
	}
	// Upper case is the same UUID.
	if rec := get(t, h, "/api/v1/alerts/"+strings.ToUpper(idN(1))); rec.Code != http.StatusOK {
		t.Errorf("GET upper-case id = %d", rec.Code)
	}

	for name, id := range map[string]string{
		"unknown id":    "01a30000-0000-7000-8000-000000000099",
		"not a UUID":    "Zq9marker",
		"SQL":           url.PathEscape("1' OR '1'='1"),
		"empty-looking": "%20",
	} {
		t.Run(name, func(t *testing.T) {
			rec := get(t, h, "/api/v1/alerts/"+id)
			if rec.Code != http.StatusNotFound {
				t.Fatalf("status = %d, want 404", rec.Code)
			}
			if p := decodeProblem(t, rec); p.Code != string(httpserver.CodeNotFound) || strings.Contains(rec.Body.String(), "Zq9marker") {
				t.Errorf("problem = %+v", p)
			}
		})
	}
}

func TestStoreErrorsAre500WithoutInternals(t *testing.T) {
	s := &fakeStore{err: errors.New(`list alerts: ERROR: relation "alerts" does not exist (SQLSTATE 42P01)`)}
	for _, target := range []string{"/api/v1/alerts", "/api/v1/alerts/" + idN(1)} {
		rec := get(t, handler(s), target)
		if rec.Code != http.StatusInternalServerError {
			t.Errorf("%s: status = %d, want 500", target, rec.Code)
			continue
		}
		if p := decodeProblem(t, rec); p.Code != string(httpserver.CodeInternalError) || strings.Contains(rec.Body.String(), "SQLSTATE") {
			t.Errorf("%s: problem leaks internals: %s", target, rec.Body)
		}
	}
}

func TestCursorRoundTrip(t *testing.T) {
	for _, at := range []time.Time{t0, time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(1969, 7, 20, 20, 17, 40, 123456000, time.UTC)} {
		p := store.Position{OccurredAt: at, ID: idN(7)}
		got, err := decodeCursor(encodeCursor(p))
		if err != nil || !got.OccurredAt.Equal(at) || got.ID != p.ID {
			t.Errorf("round trip of %s = %+v, %v", at, got, err)
		}
	}
}
