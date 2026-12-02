package httpserver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
)

func discardLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(io.Discard, nil))
}

func TestResolveRequestID(t *testing.T) {
	tests := []struct {
		name     string
		incoming string
		keep     bool
	}{
		{"well-formed id is kept", "client-abc_123.x", true},
		{"64 characters is kept", strings.Repeat("a", 64), true},
		{"uuid is kept", "0193a1b2-7c3d-7e4f-8a9b-0c1d2e3f4a5b", true},
		{"empty is replaced", "", false},
		{"65 characters is replaced", strings.Repeat("a", 65), false},
		{"space is replaced", "has space", false},
		{"CR/LF is replaced", "line\r\nbreak", false},
		{"trailing newline is replaced", "abc\n", false},
		{"quote is replaced", `quote"`, false},
		{"JSON is replaced", "{json}", false},
		{"non-ASCII is replaced", "idé", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := resolveRequestID(tt.incoming)
			if tt.keep {
				if got != tt.incoming {
					t.Errorf("resolveRequestID(%q) = %q, want it kept", tt.incoming, got)
				}
				return
			}
			if got == tt.incoming {
				t.Errorf("resolveRequestID(%q) kept the unsafe id", tt.incoming)
			}
			if !validRequestID.MatchString(got) {
				t.Errorf("generated id %q is not itself a valid id", got)
			}
		})
	}
}

func TestGeneratedRequestIDsDiffer(t *testing.T) {
	if a, b := resolveRequestID(""), resolveRequestID(""); a == b {
		t.Errorf("two generated ids are equal: %q", a)
	}
}

func TestWithRequestID(t *testing.T) {
	tests := []struct {
		name     string
		incoming string
		wantSame bool
	}{
		{"valid incoming id is echoed", "req-42", true},
		{"missing id is generated", "", false},
		{"invalid incoming id is replaced", "bad id;drop", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var logs bytes.Buffer
			log := slog.New(slog.NewJSONHandler(&logs, nil))

			var seenInHandler string
			h := WithRequestID(log, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				seenInHandler = RequestID(r.Context())
				w.WriteHeader(http.StatusTeapot)
			}))

			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/v1/alerts", nil)
			if tt.incoming != "" {
				req.Header.Set(RequestIDHeader, tt.incoming)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)

			echoed := rec.Header().Get(RequestIDHeader)
			if tt.wantSame && echoed != tt.incoming {
				t.Errorf("echoed id = %q, want %q", echoed, tt.incoming)
			}
			if !tt.wantSame && (echoed == tt.incoming || !validRequestID.MatchString(echoed)) {
				t.Errorf("echoed id = %q, want a new valid id", echoed)
			}
			if seenInHandler != echoed {
				t.Errorf("handler saw id %q, response echoed %q", seenInHandler, echoed)
			}

			var line struct {
				Msg       string `json:"msg"`
				RequestID string `json:"requestId"`
				Status    int    `json:"status"`
				Path      string `json:"path"`
			}
			if err := json.Unmarshal(logs.Bytes(), &line); err != nil {
				t.Fatalf("access log is not one JSON line: %v: %s", err, logs.String())
			}
			if line.RequestID != echoed || line.Status != http.StatusTeapot || line.Path != "/api/v1/alerts" {
				t.Errorf("access log = %+v, want requestId %q, status 418, path /api/v1/alerts", line, echoed)
			}
		})
	}
}

func TestHealthEndpoints(t *testing.T) {
	ok := func(context.Context) error { return nil }
	internalErr := errors.New("dial tcp 10.0.0.5:5432: connect: password authentication failed for user walletrisk_app")
	fails := func(context.Context) error { return internalErr }
	hangs := func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }

	tests := []struct {
		name        string
		path        string
		checks      []ReadinessCheck
		wantStatus  int
		wantFailing []string
	}{
		{name: "healthz with no checks", path: "/healthz", wantStatus: http.StatusOK},
		{
			name:       "healthz ignores failing readiness checks",
			path:       "/healthz",
			checks:     []ReadinessCheck{{"postgres", fails}},
			wantStatus: http.StatusOK,
		},
		{name: "readyz with no checks", path: "/readyz", wantStatus: http.StatusOK},
		{
			name:       "readyz all checks pass",
			path:       "/readyz",
			checks:     []ReadinessCheck{{"postgres", ok}, {"kafka", ok}},
			wantStatus: http.StatusOK,
		},
		{
			name:        "readyz one check fails",
			path:        "/readyz",
			checks:      []ReadinessCheck{{"postgres", fails}, {"kafka", ok}},
			wantStatus:  http.StatusServiceUnavailable,
			wantFailing: []string{"postgres"},
		},
		{
			name:        "readyz lists every failing check in order",
			path:        "/readyz",
			checks:      []ReadinessCheck{{"postgres", fails}, {"kafka", ok}, {"partitions", fails}},
			wantStatus:  http.StatusServiceUnavailable,
			wantFailing: []string{"postgres", "partitions"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := NewHandler(discardLogger(), Options{Checks: tt.checks})
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, tt.path, nil))

			if rec.Code != tt.wantStatus {
				t.Errorf("status = %d, want %d", rec.Code, tt.wantStatus)
			}
			if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
				t.Errorf("Content-Type = %q, want application/json", ct)
			}
			if rec.Header().Get(RequestIDHeader) == "" {
				t.Error("no X-Request-Id in the response")
			}
			body := rec.Body.String()
			if strings.Contains(body, internalErr.Error()) || strings.Contains(body, "10.0.0.5") {
				t.Errorf("body leaks internal error text: %s", body)
			}
			var got healthResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
				t.Fatalf("body is not JSON: %v: %s", err, body)
			}
			if !slices.Equal(got.Failing, tt.wantFailing) {
				t.Errorf("failing = %v, want %v", got.Failing, tt.wantFailing)
			}
		})
	}

	t.Run("readyz times out a hanging check", func(t *testing.T) {
		h := NewHandler(discardLogger(), Options{Checks: []ReadinessCheck{{"kafka", hangs}}})
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/readyz", nil))
		if rec.Code != http.StatusServiceUnavailable {
			t.Errorf("status = %d, want 503", rec.Code)
		}
	})

	t.Run("readyz logs the internal error with the request id", func(t *testing.T) {
		var logs bytes.Buffer
		h := NewHandler(slog.New(slog.NewJSONHandler(&logs, nil)), Options{Checks: []ReadinessCheck{{"postgres", fails}}})
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/readyz", nil)
		req.Header.Set(RequestIDHeader, "probe-1")
		h.ServeHTTP(httptest.NewRecorder(), req)
		if out := logs.String(); !strings.Contains(out, `"requestId":"probe-1"`) || !strings.Contains(out, internalErr.Error()) {
			t.Errorf("log does not carry the request id and the check error: %s", out)
		}
	})

	t.Run("wrong method is rejected", func(t *testing.T) {
		rec := httptest.NewRecorder()
		NewHandler(discardLogger(), Options{}).ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/healthz", nil))
		if rec.Code != http.StatusMethodNotAllowed {
			t.Errorf("POST /healthz = %d, want 405", rec.Code)
		}
	})
}
