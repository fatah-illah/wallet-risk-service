package consumer

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/fatah-illah/wallet-risk-service/internal/rules"
	"github.com/fatah-illah/wallet-risk-service/internal/store"
	"github.com/fatah-illah/wallet-risk-service/internal/testsupport"
)

// One PostgreSQL and one Kafka container for the package. Each test gets its own database, topic
// and consumer group, so tests do not see each other's records, rows or offsets.
var (
	pg       *testsupport.Postgres
	kafka    *testsupport.Kafka
	producer *kgo.Client
	admin    *kadm.Client
	seq      atomic.Int64
)

func TestMain(m *testing.M) {
	flag.Parse()
	if testing.Short() {
		fmt.Println("skipping consumer integration tests in -short mode")
		os.Exit(0)
	}
	os.Exit(run(m))
}

func run(m *testing.M) int {
	ctx := context.Background()
	var wg sync.WaitGroup
	var pgErr, kafkaErr error
	wg.Go(func() { pg, pgErr = testsupport.StartPostgres(ctx) })
	wg.Go(func() { kafka, kafkaErr = testsupport.StartKafka(ctx) })
	wg.Wait()
	defer func() {
		if pg != nil {
			_ = testcontainers.TerminateContainer(pg.Container)
		}
		if kafka != nil {
			_ = testcontainers.TerminateContainer(kafka.Container)
		}
	}()
	if err := errors.Join(pgErr, kafkaErr); err != nil {
		fmt.Fprintln(os.Stderr, "start containers:", err)
		return 1
	}

	var err error
	producer, err = kgo.NewClient(kgo.SeedBrokers(kafka.Broker))
	if err != nil {
		fmt.Fprintln(os.Stderr, "producer:", err)
		return 1
	}
	defer producer.Close()
	admin = kadm.NewClient(producer)
	return m.Run()
}

// fixture is one test's topic, group and migrated database.
type fixture struct {
	topic, group string
	pool         *pgxpool.Pool
	events       *store.Events
}

func newFixture(t *testing.T) fixture {
	t.Helper()
	n := seq.Add(1)
	f := fixture{topic: fmt.Sprintf("wallet.transfers.t%d", n), group: fmt.Sprintf("group-t%d", n)}
	// Several partitions, as in compose, so per-partition offsets are what the tests check.
	if _, err := admin.CreateTopic(t.Context(), 3, 1, nil, f.topic); err != nil {
		t.Fatalf("create topic: %v", err)
	}
	pool, err := store.Open(t.Context(), pg.NewDatabase(t), discardLogger())
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(pool.Close)
	f.pool, f.events = pool, store.NewEvents(pool, rules.DefaultConfig())
	return f
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(io.Discard, nil))
}

// produce publishes one record synchronously and returns it with its partition and offset.
func (f fixture) produce(t *testing.T, key string, value []byte) *kgo.Record {
	t.Helper()
	r := &kgo.Record{Topic: f.topic, Key: []byte(key), Value: value}
	if err := producer.ProduceSync(t.Context(), r).FirstErr(); err != nil {
		t.Fatalf("produce: %v", err)
	}
	return r
}

// running is a consumer started in the background.
type running struct {
	*Consumer
	cancel context.CancelFunc
	done   chan error
}

// start runs a consumer of the fixture's topic and group with the given store.
func (f fixture) start(t *testing.T, s Store) *running {
	t.Helper()
	c, err := New(Config{Brokers: []string{kafka.Broker}, Topic: f.topic, Group: f.group}, s, discardLogger())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	r := &running{Consumer: c, cancel: cancel, done: make(chan error, 1)}
	go func() { r.done <- c.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-r.done:
			if err != nil {
				t.Logf("consumer stopped with: %v", err)
			}
		case <-time.After(30 * time.Second):
			t.Error("consumer did not stop within 30s")
		}
	})
	return r
}

// stop cancels the consumer and returns what Run returned.
func (r *running) stop(t *testing.T) error {
	t.Helper()
	r.cancel()
	select {
	case err := <-r.done:
		r.done <- err // keep it for the cleanup
		return err
	case <-time.After(30 * time.Second):
		t.Fatal("consumer did not stop within 30s")
		return nil
	}
}

// waitFor polls cond until it holds or 30 s pass.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// committed returns the group's committed offset for the partition, or -1 if none.
func (f fixture) committed(t *testing.T, partition int32) int64 {
	t.Helper()
	offsets, err := admin.FetchOffsets(t.Context(), f.group)
	if err != nil {
		t.Fatalf("fetch offsets: %v", err)
	}
	o, ok := offsets.Lookup(f.topic, partition)
	if !ok {
		return -1
	}
	if o.Err != nil {
		t.Fatalf("fetch offset: %v", o.Err)
	}
	return o.At
}

func (f fixture) count(t *testing.T, table string) int {
	t.Helper()
	var n int
	if err := f.pool.QueryRow(t.Context(), "SELECT count(*) FROM "+table).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}
