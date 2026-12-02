// Package consumer reads wallet events from Kafka, records them in the database, and commits each
// offset only after the database transaction for its record has committed.
package consumer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/fatah-illah/wallet-risk-service/internal/event"
	"github.com/fatah-illah/wallet-risk-service/internal/store"
)

// Fixed names (docs/PLAN.md, "Topics").
const (
	Topic = "wallet.transfers"
	Group = "wallet-risk-service"
)

// Bounds for the work done after shutdown has started, so the record in flight can finish and
// its offset be committed although the run context is already cancelled.
const (
	recordTimeout = 5 * time.Second
	commitTimeout = 5 * time.Second
)

// Store records one valid event, and the alerts it raises, in one database transaction. A
// duplicate eventId writes nothing. *store.Events implements it; tests wrap it.
type Store interface {
	Record(ctx context.Context, ev event.Event) (store.Result, error)
}

// Config names the brokers, topic and consumer group.
type Config struct {
	Brokers []string
	Topic   string
	Group   string
}

// Stats counts records by outcome since the consumer started.
type Stats struct {
	Processed          int64 // a known event, recorded for the first time
	Duplicate          int64 // an eventId already recorded: skipped
	SkippedUnknownType int64 // an unknown eventType: recorded and skipped
	Invalid            int64 // a poison message: logged and skipped (the DLQ comes in B7)
	Alerts             int64 // alerts raised, over all rules
}

// Consumer is one member of the consumer group.
type Consumer struct {
	client *kgo.Client
	store  Store
	log    *slog.Logger

	processed, duplicate, unknownType, invalid, alerts atomic.Int64
}

// New creates the Kafka client. It does not contact the brokers until Run or Ping.
func New(cfg Config, store Store, log *slog.Logger) (*Consumer, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topic),
		// A new group starts from the oldest record.
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		// Offsets are committed by Run, after the database commit, never in the background.
		kgo.DisableAutoCommit(),
		// No rebalance while a polled batch is being processed and committed; Run allows it
		// between batches. So a partition is never revoked with processed but uncommitted records.
		kgo.BlockRebalanceOnPoll(),
	)
	if err != nil {
		return nil, fmt.Errorf("kafka client: %w", err)
	}
	return &Consumer{client: client, store: store, log: log}, nil
}

// Ping is the Kafka readiness check: it fails when no broker can be reached.
func (c *Consumer) Ping(ctx context.Context) error {
	return c.client.Ping(ctx)
}

// Stats returns the current counts.
func (c *Consumer) Stats() Stats {
	return Stats{
		Processed:          c.processed.Load(),
		Duplicate:          c.duplicate.Load(),
		SkippedUnknownType: c.unknownType.Load(),
		Invalid:            c.invalid.Load(),
		Alerts:             c.alerts.Load(),
	}
}

// Run consumes until ctx is cancelled, then finishes the record in flight, commits the offsets
// of the records it has processed, and leaves the group. It returns nil after a clean shutdown.
//
// If recording an event or committing an offset fails, Run commits what was processed before it
// and returns the error, leaving the failed record uncommitted; the record is redelivered to the
// next member that takes the partition (a restarted instance). Retrying in place, with backoff and
// a paused partition, comes in B7.
func (c *Consumer) Run(ctx context.Context) error {
	defer c.leave(ctx)

	for {
		fetches := c.client.PollFetches(ctx)
		if ctx.Err() != nil && fetches.Empty() {
			return nil
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			if !errors.Is(err, context.Canceled) {
				c.log.Warn("fetch error", "topic", topic, "partition", partition, "error", err)
			}
		})

		// The last processed record of each partition: its offset + 1 is what gets committed.
		last := map[int32]*kgo.Record{}
		var procErr error
		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			for _, r := range p.Records {
				// Stop between records, never inside one, once shutdown or a failure starts.
				if procErr != nil || ctx.Err() != nil {
					return
				}
				if err := c.handle(ctx, r); err != nil {
					procErr = err
					return
				}
				last[p.Partition] = r
			}
		})

		if err := c.commit(ctx, last); err != nil {
			return errors.Join(procErr, err)
		}
		if procErr != nil {
			return procErr
		}
		c.client.AllowRebalance()
		if ctx.Err() != nil {
			return nil
		}
	}
}

// handle decodes and records one record. It returns an error only when the record could not be
// recorded, i.e. when its offset must not be committed.
func (c *Consumer) handle(ctx context.Context, r *kgo.Record) error {
	ev, err := event.Decode(r.Key, r.Value)
	if err != nil {
		// The reason names the field and the rule; the value itself is never logged.
		c.invalid.Add(1)
		c.log.Warn("invalid message skipped", "partition", r.Partition, "offset", r.Offset, "reason", err.Error())
		return nil
	}
	log := c.log.With("eventId", ev.ID, "eventType", ev.Type, "partition", r.Partition, "offset", r.Offset)

	// The transaction runs to completion even if shutdown starts meanwhile.
	recCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), recordTimeout)
	defer cancel()
	res, err := c.store.Record(recCtx, ev)
	if err != nil {
		return fmt.Errorf("record event %s (partition %d, offset %d): %w", ev.ID, r.Partition, r.Offset, err)
	}
	for _, rule := range res.Alerts {
		c.alerts.Add(1)
		log.Info("alert raised", "rule", rule, "walletId", ev.WalletID)
	}

	switch {
	case res.Duplicate:
		c.duplicate.Add(1)
		log.Debug("duplicate event skipped")
	case ev.Transfer == nil && ev.TopUp == nil:
		c.unknownType.Add(1)
		log.Info("unknown event type recorded and skipped")
	default:
		c.processed.Add(1)
		log.Debug("event processed")
	}
	return nil
}

// leave leaves the group, so its partitions move to other members at once instead of after the
// session timeout, and closes the client. With auto-commit off, nothing is committed here.
func (c *Consumer) leave(ctx context.Context) {
	leaveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), commitTimeout)
	defer cancel()
	// Leaving waits for any rebalance in progress, and BlockRebalanceOnPoll holds a rebalance
	// until AllowRebalance. Everything this member will commit is committed by now.
	c.client.AllowRebalance()
	if err := c.client.LeaveGroupContext(leaveCtx); err != nil {
		c.log.Warn("leave consumer group", "error", err)
	}
	c.client.Close()
	c.log.Info("consumer stopped")
}

// commit commits the offsets after the given records. It runs after the database commits, and
// also during shutdown, so it does not use the run context.
func (c *Consumer) commit(ctx context.Context, last map[int32]*kgo.Record) error {
	if len(last) == 0 {
		return nil
	}
	records := make([]*kgo.Record, 0, len(last))
	for _, r := range last {
		records = append(records, r)
	}
	commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), commitTimeout)
	defer cancel()
	if err := c.client.CommitRecords(commitCtx, records...); err != nil {
		return fmt.Errorf("commit offsets: %w", err)
	}
	return nil
}
