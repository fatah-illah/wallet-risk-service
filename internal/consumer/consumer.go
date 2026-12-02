// Package consumer reads wallet events from Kafka, records them in the database, and commits each
// offset only after the database transaction for its record has committed (or after the record
// has been written to the dead-letter topic).
//
// Each assigned partition has its own worker goroutine, which handles that partition's records
// one at a time, in order. A worker that must retry pauses fetching for its partition only; the
// other partitions keep going.
package consumer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/fatah-illah/wallet-risk-service/internal/event"
	"github.com/fatah-illah/wallet-risk-service/internal/metrics"
	"github.com/fatah-illah/wallet-risk-service/internal/store"
)

// Fixed names (docs/PLAN.md, "Topics").
const (
	Topic    = "wallet.transfers"
	DLQTopic = "wallet.transfers.dlq"
	Group    = "wallet-risk-service"
)

// Defaults for Config (docs/PLAN.md, "Infrastructure errors" and "DLQ").
const (
	DefaultRetryBase          = 100 * time.Millisecond
	DefaultRetryMax           = 30 * time.Second
	DefaultProcessingAttempts = 5
	DefaultLagInterval        = 15 * time.Second
)

// Bounds for work that must finish although shutdown or a rebalance has started.
const (
	recordTimeout = 5 * time.Second  // one database transaction
	dlqTimeout    = 10 * time.Second // one DLQ write, until the broker acknowledges it
	commitTimeout = 5 * time.Second  // one offset commit, and leaving the group
	pingTimeout   = 2 * time.Second  // the database check after a processing error
)

// queueSize bounds the records handed to one partition's worker but not yet handled. When it is
// full the poll loop waits, which slows fetching for every partition until the worker catches
// up. A retrying worker pauses its partition, so its queue does not keep growing.
const queueSize = 10_000

// Store records one valid event, and the alerts it raises, in one database transaction, and
// answers Ping. *store.Events implements it; tests wrap it.
type Store interface {
	Record(ctx context.Context, ev event.Event) (store.Result, error)
	Ping(ctx context.Context) error
}

// Committer commits the group's offset for a partition up to and including the given records.
// The Kafka client implements it and is what the consumer uses; tests in this package wrap it to
// stop the consumer at a chosen point (docs/PLAN.md, "Crash-point tests").
type Committer interface {
	CommitRecords(ctx context.Context, rs ...*kgo.Record) error
}

// Config names the brokers, topics and group, and sets the retry policy. Zero retry fields take
// the defaults.
type Config struct {
	Brokers  []string
	Topic    string
	DLQTopic string
	Group    string

	RetryBase          time.Duration
	RetryMax           time.Duration
	ProcessingAttempts int
	// LagInterval is how often the consumer lag metric is refreshed.
	LagInterval time.Duration
}

// Stats counts records by outcome since the consumer started. It is read from the metrics, which
// are the only count.
type Stats struct {
	Processed          int64 // a known event, recorded for the first time
	Duplicate          int64 // an eventId already recorded: skipped
	SkippedUnknownType int64 // an unknown eventType: recorded and skipped
	Invalid            int64 // a poison message (sent to the DLQ)
	Alerts             int64 // alerts raised, over all rules
	Retries            int64 // retries scheduled, of a database write or a DLQ write
	DLQ                int64 // records written to the DLQ and acknowledged
}

// Consumer is one member of the consumer group.
type Consumer struct {
	cfg    Config
	client *kgo.Client
	store  Store
	// committer is the client itself; only a test in this package replaces it, before Run.
	committer Committer
	metrics   *metrics.Metrics
	log       *slog.Logger

	mu      sync.Mutex
	workers map[int32]*worker

	// infraRetrying counts the partitions waiting out an infrastructure error; Ready fails while
	// it is above zero.
	infraRetrying atomic.Int64
}

// New creates the Kafka client, which consumes the topic and produces to the DLQ. It does not
// contact the brokers until Run or Ping. The consumer records its counts in m.
func New(cfg Config, s Store, m *metrics.Metrics, log *slog.Logger) (*Consumer, error) {
	if cfg.RetryBase <= 0 {
		cfg.RetryBase = DefaultRetryBase
	}
	if cfg.RetryMax <= 0 {
		cfg.RetryMax = DefaultRetryMax
	}
	if cfg.ProcessingAttempts <= 0 {
		cfg.ProcessingAttempts = DefaultProcessingAttempts
	}
	if cfg.LagInterval <= 0 {
		cfg.LagInterval = DefaultLagInterval
	}
	c := &Consumer{cfg: cfg, store: s, metrics: m, log: log, workers: map[int32]*worker{}}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topic),
		// A new group starts from the oldest record.
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		// Offsets are committed by the workers, after the database commit or the DLQ
		// acknowledgement, never in the background.
		kgo.DisableAutoCommit(),
		kgo.OnPartitionsAssigned(c.assigned),
		kgo.OnPartitionsRevoked(c.revoked),
		kgo.OnPartitionsLost(c.revoked),
		// DLQ writes: acknowledged by all in-sync replicas, idempotent (the default, stated here
		// so it is not lost), and failed after a bounded time so a worker can retry them.
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordDeliveryTimeout(dlqTimeout),
	)
	if err != nil {
		return nil, fmt.Errorf("kafka client: %w", err)
	}
	c.client = client
	c.committer = client
	return c, nil
}

// Ping is the Kafka readiness check: it fails when no broker can be reached.
func (c *Consumer) Ping(ctx context.Context) error {
	return c.client.Ping(ctx)
}

// Ready is the consumer readiness check: it fails while any partition is paused for an
// infrastructure error (database or DLQ write). It never returns the error's text.
func (c *Consumer) Ready(context.Context) error {
	if n := c.infraRetrying.Load(); n > 0 {
		return fmt.Errorf("%d partition(s) retrying after an infrastructure error", n)
	}
	return nil
}

// Stats returns the current counts.
func (c *Consumer) Stats() Stats {
	sum := func(col prometheus.Collector, match map[string]string) int64 {
		return int64(metrics.Sum(col, match))
	}
	m := c.metrics
	return Stats{
		Processed:          sum(m.EventsProcessed, map[string]string{"result": metrics.ResultRecorded}),
		Duplicate:          sum(m.EventsProcessed, map[string]string{"result": metrics.ResultDuplicate}),
		SkippedUnknownType: sum(m.EventsProcessed, map[string]string{"result": metrics.ResultUnknownType}),
		Invalid:            sum(m.DLQWrites, map[string]string{"class": classPoison}),
		Alerts:             sum(m.AlertsRaised, nil),
		Retries:            sum(m.Retries, nil),
		DLQ:                sum(m.DLQWrites, nil),
	}
}

// reportLag sets the consumer lag metric every LagInterval until ctx is cancelled: for each
// partition of the topic, the records between the group's committed offset and the partition's
// end. It is computed from the broker, so it keeps growing while partitions are paused.
func (c *Consumer) reportLag(ctx context.Context) {
	admin := kadm.NewClient(c.client)
	ticker := time.NewTicker(c.cfg.LagInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		lagCtx, cancel := context.WithTimeout(ctx, c.cfg.LagInterval)
		lags, err := admin.Lag(lagCtx, c.cfg.Group)
		cancel()
		group := lags[c.cfg.Group]
		if err != nil || group.Error() != nil {
			continue // kept as last seen; the next tick tries again
		}
		for partition, l := range group.Lag[c.cfg.Topic] {
			if l.Err == nil {
				c.metrics.ConsumerLag.WithLabelValues(metrics.Partition(partition)).Set(float64(l.Lag))
			}
		}
	}
}

// Run consumes until ctx is cancelled, then stops every worker (a worker finishes the record in
// flight and commits it; a worker in a backoff stops at once without committing), and leaves the
// group. It returns nil after a clean shutdown.
func (c *Consumer) Run(ctx context.Context) error {
	defer c.shutdown(ctx)
	go c.reportLag(ctx)

	for {
		fetches := c.client.PollFetches(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if fetches.IsClientClosed() {
			return errors.New("kafka client closed")
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			if !errors.Is(err, context.Canceled) {
				c.log.Warn("fetch error", "topic", topic, "partition", partition, "error", err)
			}
		})
		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			c.mu.Lock()
			w := c.workers[p.Partition]
			c.mu.Unlock()
			if w == nil {
				return // revoked meanwhile; the next owner reads these records
			}
			for _, r := range p.Records {
				select {
				case w.queue <- r:
				case <-w.done:
					return
				case <-ctx.Done():
					return
				}
			}
		})
	}
}

// shutdown stops the workers while this member still owns their partitions, so their final
// commits count, then leaves the group and closes the client.
func (c *Consumer) shutdown(ctx context.Context) {
	c.mu.Lock()
	all := make([]int32, 0, len(c.workers))
	for p := range c.workers {
		all = append(all, p)
	}
	c.mu.Unlock()
	c.stopWorkers(all)

	leaveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), commitTimeout)
	defer cancel()
	if err := c.client.LeaveGroupContext(leaveCtx); err != nil {
		c.log.Warn("leave consumer group", "error", err)
	}
	c.client.Close()
	c.log.Info("consumer stopped")
}

// assigned starts a worker for each new partition of the topic.
func (c *Consumer) assigned(_ context.Context, _ *kgo.Client, assigned map[string][]int32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, p := range assigned[c.cfg.Topic] {
		if c.workers[p] != nil {
			continue
		}
		w := newWorker(c, p)
		c.workers[p] = w
		go w.run()
	}
}

// revoked stops the workers of partitions this member no longer owns (revoked in a rebalance, or
// lost). It returns when they have stopped, so their last commits happen before the partitions
// move. franz-go also calls it with no partitions at the end of a group session: nothing stops.
func (c *Consumer) revoked(_ context.Context, _ *kgo.Client, revoked map[string][]int32) {
	c.stopWorkers(revoked[c.cfg.Topic])
}

// stopWorkers stops the workers of the given partitions and waits for them.
func (c *Consumer) stopWorkers(partitions []int32) {
	c.mu.Lock()
	var stopping []*worker
	for _, p := range partitions {
		if w := c.workers[p]; w != nil {
			stopping = append(stopping, w)
			delete(c.workers, p)
		}
	}
	c.mu.Unlock()

	for _, w := range stopping {
		close(w.quit)
	}
	for _, w := range stopping {
		<-w.done
	}
}
