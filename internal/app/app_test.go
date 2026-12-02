package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/fatah-illah/wallet-risk-service/internal/config"
	"github.com/fatah-illah/wallet-risk-service/internal/consumer"
	"github.com/fatah-illah/wallet-risk-service/internal/httpserver"
	"github.com/fatah-illah/wallet-risk-service/internal/testsupport"
)

func discardLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(io.Discard, nil))
}

func TestServeAnswersThenShutsDownWhenContextIsCancelled(t *testing.T) {
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	log := discardLogger()
	srv := httpserver.New(ln.Addr().String(), log, httpserver.Options{})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- serve(ctx, srv, ln, log) }()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+ln.Addr().String()+"/healthz", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET /healthz: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /healthz = %d, want 200", resp.StatusCode)
	}

	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("serve returned %v, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("serve did not return after the context was cancelled")
	}
}

func TestRunFailsWhenThePortIsTaken(t *testing.T) {
	// Taking the port on loopback is enough: Run's wildcard bind on the same port then fails.
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	addr, ok := ln.Addr().(*net.TCPAddr)
	if !ok {
		t.Fatalf("listener address %T is not a *net.TCPAddr", ln.Addr())
	}

	err = Run(context.Background(), config.Config{HTTPPort: addr.Port}, discardLogger())
	if !errors.Is(err, syscall.EADDRINUSE) {
		t.Fatalf("Run on taken port %d returned %v, want EADDRINUSE", addr.Port, err)
	}
}

// freePort returns a TCP port that was free a moment ago.
func freePort(t *testing.T) int {
	t.Helper()
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	addr, ok := ln.Addr().(*net.TCPAddr)
	if !ok {
		t.Fatalf("listener address %T is not a *net.TCPAddr", ln.Addr())
	}
	return addr.Port
}

// readyz returns the status and the failing check names of GET /readyz, or 0 if the server does
// not answer.
func readyz(t *testing.T, port int) (int, []string) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, fmt.Sprintf("http://127.0.0.1:%d/readyz", port), nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, nil
	}
	defer func() { _ = resp.Body.Close() }()
	var body struct {
		Failing []string `json:"failing"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&body)
	return resp.StatusCode, body.Failing
}

func waitFor(t *testing.T, what string, timeout time.Duration, cond func() bool) {
	t.Helper()
	if !eventually(timeout, cond) {
		t.Fatalf("timed out after %s waiting for %s", timeout, what)
	}
}

// eventually polls cond until it holds or timeout passes, and reports whether it held.
func eventually(timeout time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(100 * time.Millisecond)
	}
	return true
}

// topUp is a valid TopUpCompleted event; n makes its ids unique, wallet picks the key.
func topUp(n, wallet int) (key string, value []byte) {
	key = fmt.Sprintf("01a1f3e0-0000-7000-8000-%012d", wallet)
	value = fmt.Appendf(nil, `{"eventId":"01a24000-0000-7000-8000-%012d","eventType":"TopUpCompleted","schemaVersion":1,`+
		`"occurredAt":"2026-12-02T08:10:%02d.000Z","walletId":%q,"payload":{"topUpId":"01a24100-0000-7000-8000-%012d",`+
		`"walletId":%q,"amount":1000,"currency":"IDR"}}`, n, n%60, key, n, key)
	return key, value
}

// TestPostgresOutageRetriesWithoutDLQAndLosesNothing runs the whole service against real
// PostgreSQL and Kafka, stops PostgreSQL while events arrive, and starts it again:
//   - before: /readyz is 200;
//   - during: /readyz is 503 naming postgres and consumer, and nothing goes to the DLQ;
//   - after: /readyz is 200 again, and every event is recorded exactly once.
func TestPostgresOutageRetriesWithoutDLQAndLosesNothing(t *testing.T) {
	if testing.Short() {
		t.Skip("needs Docker")
	}
	pg, err := testsupport.StartPostgresOnPort(t.Context(), freePort(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(pg.Container) })
	kafka, err := testsupport.StartKafka(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(kafka.Container) })

	kc, err := kgo.NewClient(kgo.SeedBrokers(kafka.Broker))
	if err != nil {
		t.Fatal(err)
	}
	defer kc.Close()
	admin := kadm.NewClient(kc)
	for topic, partitions := range map[string]int32{consumer.Topic: 6, consumer.DLQTopic: 1} {
		if _, err := admin.CreateTopic(t.Context(), partitions, 1, nil, topic); err != nil {
			t.Fatalf("create %s: %v", topic, err)
		}
	}
	produce := func(from, to int) {
		for n := from; n <= to; n++ {
			key, value := topUp(n, n%8) // 8 wallets, spread over the partitions
			if err := kc.ProduceSync(t.Context(), &kgo.Record{Topic: consumer.Topic, Key: []byte(key), Value: value}).FirstErr(); err != nil {
				t.Fatalf("produce: %v", err)
			}
		}
	}

	httpPort := freePort(t)
	env := map[string]string{
		"HTTP_PORT": strconv.Itoa(httpPort), "KAFKA_BROKERS": kafka.Broker,
		"POSTGRES_HOST": pg.Host, "POSTGRES_PORT": strconv.Itoa(pg.Port), "POSTGRES_DB": testsupport.OwnerUser,
		"POSTGRES_USER": testsupport.OwnerUser, "POSTGRES_PASSWORD": testsupport.OwnerPassword,
		"POSTGRES_APP_PASSWORD": "app-password",
	}
	cfg, err := config.Load(func(k string) (string, bool) { v, ok := env[k]; return v, ok })
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- Run(ctx, cfg, discardLogger()) }()

	owner, err := pgxpool.New(t.Context(), cfg.Postgres.OwnerDSN().Reveal())
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	recorded := func() int {
		var n int
		if err := owner.QueryRow(t.Context(), "SELECT count(*) FROM processed_events").Scan(&n); err != nil {
			return -1
		}
		return n
	}

	waitFor(t, "/readyz 200 before the outage", 60*time.Second, func() bool { s, _ := readyz(t, httpPort); return s == http.StatusOK })
	produce(1, 20)
	waitFor(t, "the first 20 events", 30*time.Second, func() bool { return recorded() == 20 })

	// The outage: PostgreSQL stops, and 20 more events arrive on every partition.
	stop := 10 * time.Second
	if err := pg.Container.Stop(t.Context(), &stop); err != nil {
		t.Fatalf("stop postgres: %v", err)
	}
	produce(21, 40)
	// Not fatal: the checks below show what an outage does when this fails.
	if !eventually(30*time.Second, func() bool {
		s, failing := readyz(t, httpPort)
		return s == http.StatusServiceUnavailable && slices.Contains(failing, "postgres") && slices.Contains(failing, "consumer")
	}) {
		s, failing := readyz(t, httpPort)
		t.Errorf("during the outage /readyz = %d failing %v, want 503 naming postgres and consumer", s, failing)
	}
	time.Sleep(3 * time.Second) // several retries per partition
	if n := dlqCount(t, kafka.Broker); n != 0 {
		t.Errorf("the DLQ holds %d records during a database outage, want 0", n)
	}

	if err := pg.Container.Start(t.Context()); err != nil {
		t.Fatalf("start postgres: %v", err)
	}
	// The retry wait is capped at 30 s, so recovery takes at most about that long.
	waitFor(t, "/readyz 200 after the outage", 90*time.Second, func() bool { s, _ := readyz(t, httpPort); return s == http.StatusOK })
	if !eventually(30*time.Second, func() bool { return recorded() == 40 }) {
		t.Fatalf("recorded %d of 40 events after the outage: the rest were lost", recorded())
	}

	var activity, distinct int
	if err := owner.QueryRow(t.Context(), "SELECT count(*), count(DISTINCT event_id) FROM wallet_activity").Scan(&activity, &distinct); err != nil {
		t.Fatal(err)
	}
	if activity != 40 || distinct != 40 {
		t.Errorf("wallet_activity rows = %d (%d distinct), want 40", activity, distinct)
	}
	if n := dlqCount(t, kafka.Broker); n != 0 {
		t.Errorf("the DLQ holds %d records after the outage, want 0", n)
	}

	cancel()
	if err := <-done; err != nil {
		t.Errorf("Run returned %v, want nil", err)
	}
}

// dlqCount reads the DLQ topic from the start for 2 s and returns how many records it holds.
func dlqCount(t *testing.T, broker string) int {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.ConsumeTopics(consumer.DLQTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	n := 0
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithDeadline(t.Context(), deadline)
		n += cl.PollFetches(ctx).NumRecords()
		cancel()
	}
	return n
}
