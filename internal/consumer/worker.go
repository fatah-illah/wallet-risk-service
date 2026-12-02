package consumer

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/fatah-illah/wallet-risk-service/internal/event"
	"github.com/fatah-illah/wallet-risk-service/internal/metrics"
	"github.com/fatah-illah/wallet-risk-service/internal/store"
)

// Failure classes, as written in the DLQ header dlq.error.class (docs/PLAN.md, "DLQ").
const (
	classPoison         = "poison"
	classProcessing     = "processing"
	classInfrastructure = "infrastructure" // retried, never dead-lettered
)

// DLQ header names.
const (
	HeaderErrorClass        = "dlq.error.class"
	HeaderErrorCode         = "dlq.error.code"
	HeaderAttempts          = "dlq.attempts"
	HeaderOriginalTopic     = "dlq.original.topic"
	HeaderOriginalPartition = "dlq.original.partition"
	HeaderOriginalOffset    = "dlq.original.offset"
)

// commitEvery bounds the records handled between two commits while the queue stays busy.
const commitEvery = 100

// worker handles one partition's records, one at a time, in order.
type worker struct {
	c         *Consumer
	partition int32
	queue     chan *kgo.Record
	quit      chan struct{} // closed to stop the worker
	done      chan struct{} // closed when the worker has stopped

	// Only the worker's own goroutine touches the fields below.
	paused      bool
	infra       bool        // counted in c.infraRetrying
	uncommitted *kgo.Record // the last handled record whose offset is not committed yet
	sinceCommit int
}

func newWorker(c *Consumer, partition int32) *worker {
	return &worker{
		c: c, partition: partition,
		queue: make(chan *kgo.Record, queueSize),
		quit:  make(chan struct{}),
		done:  make(chan struct{}),
	}
}

// run handles records until quit is closed. On quit it finishes the record in flight (a database
// transaction or a DLQ write), commits what it has handled, and returns; a record that was
// waiting for a retry is not committed, so the partition's next owner reads it again.
func (w *worker) run() {
	defer close(w.done)
	defer w.recovered() // resume the partition and clear readiness, whatever happens

	for {
		select {
		case <-w.quit:
			w.commit()
			return
		default:
		}
		select {
		case <-w.quit:
			w.commit()
			return
		case r := <-w.queue:
			if !w.handle(r) {
				w.commit() // the records before r only
				return
			}
			w.uncommitted = r
			w.sinceCommit++
			if len(w.queue) == 0 || w.sinceCommit >= commitEvery {
				w.commit()
			}
		}
	}
}

// handle takes r to a final outcome: recorded, skipped as a duplicate, or written to the DLQ. It
// returns false only if the worker was stopped first, in which case r must not be committed.
func (w *worker) handle(r *kgo.Record) bool {
	start := time.Now()
	done := func(ok bool) bool {
		if ok {
			w.c.metrics.EventProcessing.Observe(time.Since(start).Seconds())
		}
		return ok
	}

	ev, err := event.Decode(r.Key, r.Value)
	if err != nil {
		var ie *event.InvalidError
		code := event.CodeInvalidValue
		if errors.As(err, &ie) {
			code = ie.Code
		}
		// The reason names the field and the rule; the value itself is never logged.
		w.c.log.Warn("poison message", "partition", r.Partition, "offset", r.Offset, "code", code, "reason", err.Error())
		return done(w.deadLetter(r, classPoison, code, 1))
	}
	log := w.c.log.With("eventId", ev.ID, "eventType", ev.Type, "partition", r.Partition, "offset", r.Offset)

	processingFailures := 0
	for attempt := 1; ; attempt++ {
		res, err := w.record(ev)
		if err == nil {
			w.recovered()
			w.count(res, ev, log)
			return done(true)
		}

		class := w.classify(err)
		if class == classProcessing {
			processingFailures++
			if processingFailures >= w.c.cfg.ProcessingAttempts {
				log.Error("processing failed on every attempt; sending to the DLQ", "attempts", processingFailures, "error", err)
				return done(w.deadLetter(r, classProcessing, store.ErrorCode(err), processingFailures))
			}
		}
		log.Warn("record failed; retrying", "class", class, "attempt", attempt, "error", err)
		if !w.wait(attempt, class == classInfrastructure) {
			return false
		}
	}
}

// retryClass is the class label of a retry.
func retryClass(infra bool) string {
	if infra {
		return metrics.RetryInfrastructure
	}
	return metrics.RetryProcessing
}

// record runs one database transaction. It is not cut short by shutdown: a transaction that has
// started finishes or times out.
func (w *worker) record(ev event.Event) (store.Result, error) {
	ctx, cancel := context.WithTimeout(context.Background(), recordTimeout)
	defer cancel()
	return w.c.store.Record(ctx, ev)
}

// classify tells an outage from an error of this record. An error the store calls transient is
// infrastructure; so is any other error while the database does not answer a ping.
func (w *worker) classify(err error) string {
	if store.IsTransient(err) {
		return classInfrastructure
	}
	ctx, cancel := context.WithTimeout(context.Background(), pingTimeout)
	defer cancel()
	if w.c.store.Ping(ctx) != nil {
		return classInfrastructure
	}
	return classProcessing
}

func (w *worker) count(res store.Result, ev event.Event, log *slog.Logger) {
	for _, rule := range res.Alerts {
		w.c.metrics.AlertsRaised.WithLabelValues(rule).Inc()
		log.Info("alert raised", "rule", rule, "walletId", ev.WalletID)
	}
	eventType := metrics.EventType(ev.Type)
	switch {
	case res.Duplicate:
		w.c.metrics.EventsProcessed.WithLabelValues(eventType, metrics.ResultDuplicate).Inc()
		log.Debug("duplicate event skipped")
	case ev.Transfer == nil && ev.TopUp == nil:
		w.c.metrics.EventsProcessed.WithLabelValues(eventType, metrics.ResultUnknownType).Inc()
		log.Info("unknown event type recorded and skipped")
	default:
		w.c.metrics.EventsProcessed.WithLabelValues(eventType, metrics.ResultRecorded).Inc()
		log.Debug("event processed")
	}
}

// deadLetter writes r to the DLQ with its original key and value and headers that describe the
// failure, and returns once the broker has acknowledged it. A failed write is an infrastructure
// error: it is retried indefinitely, never skipped. It returns false only if the worker was
// stopped first; r is then not committed.
func (w *worker) deadLetter(r *kgo.Record, class, code string, attempts int) bool {
	headers := []kgo.RecordHeader{
		{Key: HeaderErrorClass, Value: []byte(class)},
		{Key: HeaderErrorCode, Value: []byte(code)},
		{Key: HeaderAttempts, Value: []byte(strconv.Itoa(attempts))},
		{Key: HeaderOriginalTopic, Value: []byte(r.Topic)},
		{Key: HeaderOriginalPartition, Value: []byte(strconv.FormatInt(int64(r.Partition), 10))},
		{Key: HeaderOriginalOffset, Value: []byte(strconv.FormatInt(r.Offset, 10))},
	}
	for attempt := 1; ; attempt++ {
		// A new record for every attempt: Produce keeps the call's context in the record, and a
		// reused record would carry the previous attempt's cancelled context.
		dlq := &kgo.Record{Topic: w.c.cfg.DLQTopic, Key: r.Key, Value: r.Value, Headers: headers}
		ctx, cancel := context.WithTimeout(context.Background(), dlqTimeout)
		err := w.c.client.ProduceSync(ctx, dlq).FirstErr()
		cancel()
		if err == nil {
			w.recovered()
			w.c.metrics.DLQWrites.WithLabelValues(class, code).Inc()
			w.c.log.Warn("sent to the DLQ", "partition", r.Partition, "offset", r.Offset, "class", class, "code", code, "attempts", attempts)
			return true
		}
		w.c.log.Warn("DLQ write failed; retrying", "partition", r.Partition, "offset", r.Offset, "attempt", attempt, "error", err)
		if !w.wait(attempt, true) {
			return false
		}
	}
}

// wait pauses the partition and sleeps before retry number attempt. An infrastructure wait also
// makes the consumer not ready. It returns false, at once, if the worker is stopped meanwhile.
func (w *worker) wait(attempt int, infra bool) bool {
	w.c.metrics.Retries.WithLabelValues(retryClass(infra)).Inc()
	if !w.paused {
		w.c.client.PauseFetchPartitions(map[string][]int32{w.c.cfg.Topic: {w.partition}})
		w.c.metrics.PartitionsPaused.Inc()
		w.paused = true
	}
	w.setInfra(infra)

	t := time.NewTimer(backoff(attempt, w.c.cfg.RetryBase, w.c.cfg.RetryMax))
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-w.quit:
		return false
	}
}

// recovered resumes the partition and clears the readiness flag after a retry has succeeded.
func (w *worker) recovered() {
	if w.paused {
		w.c.client.ResumeFetchPartitions(map[string][]int32{w.c.cfg.Topic: {w.partition}})
		w.c.metrics.PartitionsPaused.Dec()
		w.paused = false
	}
	w.setInfra(false)
}

func (w *worker) setInfra(on bool) {
	if on == w.infra {
		return
	}
	w.infra = on
	if on {
		w.c.infraRetrying.Add(1)
	} else {
		w.c.infraRetrying.Add(-1)
	}
}

// commit commits the offset after the last handled record. A failed commit is logged, not
// retried: the partition may be moving to another member, and the records are then read again
// and deduplicated (or dead-lettered again; DLQ readers dedupe by the original offset headers).
func (w *worker) commit() {
	r := w.uncommitted
	if r == nil {
		return
	}
	w.uncommitted, w.sinceCommit = nil, 0
	ctx, cancel := context.WithTimeout(context.Background(), commitTimeout)
	defer cancel()
	if err := w.c.committer.CommitRecords(ctx, r); err != nil {
		w.c.log.Warn("commit offset", "partition", r.Partition, "offset", r.Offset, "error", err)
	}
}
