package consumer

import (
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/fatah-illah/wallet-risk-service/internal/event"
	"github.com/fatah-illah/wallet-risk-service/internal/metrics"
	"github.com/fatah-illah/wallet-risk-service/internal/rules"
)

func TestMetricsCountOutcomesWithBoundedLabels(t *testing.T) {
	f := newFixture(t)
	r := f.produce(t, walletID, []byte(transferJSON)) // recorded, LARGE_TRANSFER
	f.produce(t, walletID, []byte(transferJSON))      // duplicate
	// An unknown type: the type is producer text, so it must not become a label value.
	unknown := strings.Replace(strings.Replace(transferJSON, `"TransferCompleted"`, `"Frozen-7f3a9c"`, 1),
		transferEventID, "01a26000-0000-7000-8000-000000000001", 1)
	f.produce(t, walletID, []byte(unknown))
	f.produce(t, walletID, []byte(`not json`)) // poison

	c := f.start(t, f.events, func(c *Config) { c.LagInterval = 100 * time.Millisecond })
	waitFor(t, "all four records", func() bool { s := c.Stats(); return s.Processed+s.Duplicate+s.SkippedUnknownType+s.DLQ == 4 })
	lag := c.metrics.ConsumerLag.WithLabelValues(metrics.Partition(r.Partition))
	waitFor(t, "the lag of the partition to reach 0", func() bool {
		return testutil.CollectAndCount(c.metrics.ConsumerLag) > 0 && testutil.ToFloat64(lag) == 0
	})

	m := c.metrics
	for _, tc := range []struct {
		name string
		got  float64
		want float64
	}{
		{"recorded transfers", testutil.ToFloat64(m.EventsProcessed.WithLabelValues(event.TypeTransferCompleted, metrics.ResultRecorded)), 1},
		{"duplicate transfers", testutil.ToFloat64(m.EventsProcessed.WithLabelValues(event.TypeTransferCompleted, metrics.ResultDuplicate)), 1},
		{"unknown types", testutil.ToFloat64(m.EventsProcessed.WithLabelValues(metrics.EventTypeUnknown, metrics.ResultUnknownType)), 1},
		{"LARGE_TRANSFER alerts", testutil.ToFloat64(m.AlertsRaised.WithLabelValues(rules.LargeTransfer)), 1},
		{"poison DLQ writes", testutil.ToFloat64(m.DLQWrites.WithLabelValues("poison", event.CodeInvalidJSON)), 1},
		{"retries", testutil.ToFloat64(m.Retries.WithLabelValues(metrics.RetryInfrastructure)), 0},
		{"partitions paused", testutil.ToFloat64(m.PartitionsPaused), 0},
	} {
		if tc.got != tc.want {
			t.Errorf("%s = %v, want %v", tc.name, tc.got, tc.want)
		}
	}

	// Every label of every series has a value from a fixed set; none is an id or producer text.
	allowed := map[string][]string{
		"event_type": {event.TypeTransferCompleted, event.TypeTopUpCompleted, metrics.EventTypeUnknown},
		"result":     {metrics.ResultRecorded, metrics.ResultDuplicate, metrics.ResultUnknownType},
		"rule":       {rules.LargeTransfer, rules.Velocity, rules.TopUpThenDrain},
		"class":      {"poison", "processing", metrics.RetryInfrastructure},
		"code": {event.CodeInvalidJSON, event.CodeMissingField, event.CodeWrongType, event.CodeInvalidValue,
			event.CodeWalletMismatch, event.CodeUnsupportedSchemaVersion, "constraint_violation", "data_exception", "processing_failed"},
	}
	partition := regexp.MustCompile(`^[0-9]{1,4}$`)
	idLike := regexp.MustCompile(`[0-9a-fA-F]{8}-[0-9a-fA-F]{4}`)
	families, err := m.Registry().Gather()
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, fam := range families {
		names = append(names, fam.GetName())
		for _, series := range fam.GetMetric() {
			for _, lp := range series.GetLabel() {
				name, value := lp.GetName(), lp.GetValue()
				if idLike.MatchString(value) || strings.Contains(value, "Frozen") {
					t.Errorf("%s{%s=%q}: an unbounded label value", fam.GetName(), name, value)
				}
				switch {
				case name == "partition":
					if !partition.MatchString(value) {
						t.Errorf("%s{partition=%q}", fam.GetName(), value)
					}
				case allowed[name] != nil:
					if !slices.Contains(allowed[name], value) {
						t.Errorf("%s{%s=%q}: not an allowed value", fam.GetName(), name, value)
					}
				default:
					t.Errorf("%s has an unexpected label %q", fam.GetName(), name)
				}
			}
		}
	}
	for _, want := range []string{
		"wallet_risk_events_processed_total", "wallet_risk_alerts_raised_total", "wallet_risk_retries_total",
		"wallet_risk_dlq_writes_total", "wallet_risk_partitions_paused", "wallet_risk_consumer_lag_records",
		"wallet_risk_event_processing_seconds",
	} {
		if !slices.Contains(names, want) {
			t.Errorf("metric %s is missing; have %v", want, names)
		}
	}
	// Every record handled to an outcome is timed once.
	if n := histogramCount(t, m); n != 4 {
		t.Errorf("event_processing_seconds count = %d, want 4", n)
	}
}

func histogramCount(t *testing.T, m *metrics.Metrics) uint64 {
	t.Helper()
	families, err := m.Registry().Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, fam := range families {
		if fam.GetName() == "wallet_risk_event_processing_seconds" {
			return fam.GetMetric()[0].GetHistogram().GetSampleCount()
		}
	}
	return 0
}
