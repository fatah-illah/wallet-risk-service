// Package metrics defines the service's Prometheus metrics, on a registry of their own.
//
// Every label has a small, fixed set of values: event types are the known ones or "unknown",
// rules and DLQ codes are fixed lists, partitions are the topic's partitions, and HTTP routes are
// the registered patterns. Wallet ids, event ids, raw paths and error texts are never labels.
package metrics

import (
	"net/http"
	"strconv"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	dto "github.com/prometheus/client_model/go"

	"github.com/fatah-illah/wallet-risk-service/internal/event"
	"github.com/fatah-illah/wallet-risk-service/internal/rules"
)

const namespace = "wallet_risk"

// Results of an event, the result label of EventsProcessed.
const (
	ResultRecorded    = "recorded"
	ResultDuplicate   = "duplicate"
	ResultUnknownType = "unknown_type"
)

// Retry classes, the class label of Retries.
const (
	RetryInfrastructure = "infrastructure"
	RetryProcessing     = "processing"
)

// Metrics holds every metric of the service.
type Metrics struct {
	registry *prometheus.Registry

	// Consumer.
	EventsProcessed  *prometheus.CounterVec // event_type, result
	AlertsRaised     *prometheus.CounterVec // rule
	Retries          *prometheus.CounterVec // class
	DLQWrites        *prometheus.CounterVec // class, code
	PartitionsPaused prometheus.Gauge
	ConsumerLag      *prometheus.GaugeVec // partition
	EventProcessing  prometheus.Histogram

	// HTTP.
	HTTPRequests *prometheus.CounterVec   // route, status
	HTTPDuration *prometheus.HistogramVec // route
}

// New creates the metrics on a new registry. withRuntime adds the Go and process collectors,
// which the service exposes; tests leave them out.
func New(withRuntime bool) *Metrics {
	m := &Metrics{
		registry: prometheus.NewRegistry(),
		EventsProcessed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "events_processed_total",
			Help: "Events handled to an outcome, by event type (TransferCompleted, TopUpCompleted or unknown) and result (recorded, duplicate, unknown_type).",
		}, []string{"event_type", "result"}),
		AlertsRaised: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "alerts_raised_total",
			Help: "Alerts inserted, by rule.",
		}, []string{"rule"}),
		Retries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "retries_total",
			Help: "Retries scheduled, of a database write or a DLQ write, by class (infrastructure or processing).",
		}, []string{"class"}),
		DLQWrites: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "dlq_writes_total",
			Help: "Records written to the DLQ and acknowledged, by class (poison or processing) and error code.",
		}, []string{"class", "code"}),
		PartitionsPaused: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace, Name: "partitions_paused",
			Help: "Partitions whose fetching is paused while a record is retried.",
		}),
		ConsumerLag: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: namespace, Name: "consumer_lag_records",
			Help: "Records between the group's committed offset and the end of each partition of the topic.",
		}, []string{"partition"}),
		EventProcessing: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: namespace, Name: "event_processing_seconds",
			Help:    "Time from taking a record to its final outcome (recorded, skipped or dead-lettered), retries included.",
			Buckets: []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 300},
		}),
		HTTPRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "http_requests_total",
			Help: "HTTP requests by route pattern (\"unmatched\" for none) and status code.",
		}, []string{"route", "status"}),
		HTTPDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: namespace, Name: "http_request_duration_seconds",
			Help:    "HTTP request latency by route pattern (\"unmatched\" for none).",
			Buckets: prometheus.DefBuckets,
		}, []string{"route"}),
	}
	m.registry.MustRegister(m.EventsProcessed, m.AlertsRaised, m.Retries, m.DLQWrites, m.PartitionsPaused,
		m.ConsumerLag, m.EventProcessing, m.HTTPRequests, m.HTTPDuration)
	if withRuntime {
		m.registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	}

	// The known series start at zero, so they are present before the first event.
	for _, t := range []string{event.TypeTransferCompleted, event.TypeTopUpCompleted} {
		m.EventsProcessed.WithLabelValues(t, ResultRecorded)
		m.EventsProcessed.WithLabelValues(t, ResultDuplicate)
	}
	m.EventsProcessed.WithLabelValues(EventTypeUnknown, ResultUnknownType)
	m.EventsProcessed.WithLabelValues(EventTypeUnknown, ResultDuplicate)
	for _, r := range []string{rules.LargeTransfer, rules.Velocity, rules.TopUpThenDrain} {
		m.AlertsRaised.WithLabelValues(r)
	}
	m.Retries.WithLabelValues(RetryInfrastructure)
	m.Retries.WithLabelValues(RetryProcessing)
	return m
}

// EventTypeUnknown is the event_type label of every type the consumer does not know: the type is
// producer text, so it is never a label value itself.
const EventTypeUnknown = "unknown"

// EventType is the event_type label value for an event type.
func EventType(t string) string {
	if t == event.TypeTransferCompleted || t == event.TypeTopUpCompleted {
		return t
	}
	return EventTypeUnknown
}

// Partition is the partition label value.
func Partition(p int32) string {
	return strconv.FormatInt(int64(p), 10)
}

// Handler serves the registry in the Prometheus text format.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

// Registry is the registry the metrics are on, for tests and extra collectors.
func (m *Metrics) Registry() *prometheus.Registry {
	return m.registry
}

// Sum adds up the values of every counter or gauge series of c whose labels include all of
// match. The consumer's Stats reads its counts this way, so the metrics are the only count.
func Sum(c prometheus.Collector, match map[string]string) float64 {
	ch := make(chan prometheus.Metric, 64)
	go func() { c.Collect(ch); close(ch) }()
	var total float64
	for m := range ch {
		var pb dto.Metric
		if m.Write(&pb) != nil {
			continue
		}
		labels := map[string]string{}
		for _, lp := range pb.GetLabel() {
			labels[lp.GetName()] = lp.GetValue()
		}
		matched := true
		for k, v := range match {
			if labels[k] != v {
				matched = false
				break
			}
		}
		if !matched {
			continue
		}
		total += pb.GetCounter().GetValue() + pb.GetGauge().GetValue()
	}
	return total
}
