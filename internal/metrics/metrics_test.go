package metrics

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestHandlerServesEveryMetricWithTheRuntimeCollectors(t *testing.T) {
	m := New(true)
	m.EventsProcessed.WithLabelValues(EventType("SomethingNew-123"), ResultUnknownType).Inc()
	m.DLQWrites.WithLabelValues("poison", "invalid_json").Inc()
	m.ConsumerLag.WithLabelValues(Partition(3)).Set(7)
	m.EventProcessing.Observe(0.004)
	m.HTTPRequests.WithLabelValues("GET /healthz", "200").Inc()
	m.HTTPDuration.WithLabelValues("GET /healthz").Observe(0.001)

	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
	body := rec.Body.String()
	if rec.Code != http.StatusOK || !strings.HasPrefix(rec.Header().Get("Content-Type"), "text/plain") {
		t.Fatalf("GET /metrics = %d %s", rec.Code, rec.Header().Get("Content-Type"))
	}
	for _, line := range []string{
		`wallet_risk_events_processed_total{event_type="unknown",result="unknown_type"} 1`,
		`wallet_risk_events_processed_total{event_type="TransferCompleted",result="recorded"} 0`,
		`wallet_risk_alerts_raised_total{rule="VELOCITY"} 0`,
		`wallet_risk_retries_total{class="infrastructure"} 0`,
		`wallet_risk_dlq_writes_total{class="poison",code="invalid_json"} 1`,
		`wallet_risk_partitions_paused 0`,
		`wallet_risk_consumer_lag_records{partition="3"} 7`,
		`wallet_risk_event_processing_seconds_count 1`,
		`wallet_risk_http_requests_total{route="GET /healthz",status="200"} 1`,
		`wallet_risk_http_request_duration_seconds_count{route="GET /healthz"} 1`,
		`go_goroutines `,
		`process_cpu_seconds_total `,
	} {
		if !strings.Contains(body, line) {
			t.Errorf("/metrics has no line %q", line)
		}
	}
	if strings.Contains(body, "SomethingNew") {
		t.Error("an unknown event type became a label value")
	}
}
