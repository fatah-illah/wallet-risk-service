package httpserver

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/fatah-illah/wallet-risk-service/internal/metrics"
)

func TestRouterProblemsAndRouteLabels(t *testing.T) {
	m := metrics.New(false)
	h := NewHandler(discardLogger(), Options{
		Metrics: m,
		Routes: map[string]http.Handler{
			"GET /api/v1/alerts/{id}": http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte("ok"))
			}),
			"GET /boom": http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic("secret internal state") }),
		},
	})
	do := func(method, target string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), method, target, nil))
		return rec
	}

	const id = "01a30000-0000-7000-8000-000000000001"
	if rec := do(http.MethodGet, "/api/v1/alerts/"+id); rec.Code != http.StatusOK || rec.Body.String() != "ok" {
		t.Errorf("matched route = %d %q", rec.Code, rec.Body)
	}

	tests := []struct {
		name, method, target string
		status               int
		code                 Code
		allow                string
	}{
		{"unknown path", http.MethodGet, "/api/v1/nope/" + id, http.StatusNotFound, CodeNotFound, ""},
		{"wrong method", http.MethodPost, "/api/v1/alerts/" + id, http.StatusMethodNotAllowed, CodeMethodNotAllowed, "GET, HEAD"},
		{"wrong method on a probe", http.MethodDelete, "/healthz", http.StatusMethodNotAllowed, CodeMethodNotAllowed, "GET, HEAD"},
		{"panic", http.MethodGet, "/boom", http.StatusInternalServerError, CodeInternalError, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := do(tt.method, tt.target)
			if rec.Code != tt.status || rec.Header().Get("Content-Type") != "application/problem+json" || rec.Header().Get("Allow") != tt.allow {
				t.Fatalf("got %d %q Allow %q", rec.Code, rec.Header().Get("Content-Type"), rec.Header().Get("Allow"))
			}
			var p Problem
			if err := json.Unmarshal(rec.Body.Bytes(), &p); err != nil {
				t.Fatal(err)
			}
			if p.Code != tt.code || p.RequestID != rec.Header().Get(RequestIDHeader) {
				t.Errorf("problem = %+v", p)
			}
			if body := rec.Body.String(); strings.Contains(body, id) || strings.Contains(body, "secret") {
				t.Errorf("problem echoes the path or internals: %s", body)
			}
		})
	}

	// Requests are counted under their route pattern; unmatched ones under "unmatched", never the
	// raw path.
	for _, c := range []struct {
		route, status string
		want          float64
	}{
		{"GET /api/v1/alerts/{id}", "200", 1},
		{"unmatched", "404", 1},
		{"unmatched", "405", 2},
		{"GET /boom", "500", 1},
	} {
		if got := testutil.ToFloat64(m.HTTPRequests.WithLabelValues(c.route, c.status)); got != c.want {
			t.Errorf("http_requests_total{route=%q,status=%q} = %v, want %v", c.route, c.status, got, c.want)
		}
	}
	if n := testutil.CollectAndCount(m.HTTPRequests); n != 4 {
		t.Errorf("http_requests_total has %d series, want 4", n)
	}
	if n := testutil.CollectAndCount(m.HTTPDuration); n != 3 {
		t.Errorf("http_request_duration_seconds has %d series, want 3 (one per route)", n)
	}
}
