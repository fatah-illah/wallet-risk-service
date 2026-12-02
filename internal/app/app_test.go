package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"

	"github.com/fatah-illah/wallet-risk-service/internal/config"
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
	srv := httpserver.New(ln.Addr().String(), log, nil)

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

// TestRunServesReadinessFromTheDatabaseAndKafka runs the whole startup against real PostgreSQL
// and Kafka: migrations, the app role password, the app pool, the consumer, and /readyz
// reporting both checks.
func TestRunServesReadinessFromTheDatabaseAndKafka(t *testing.T) {
	if testing.Short() {
		t.Skip("needs Docker")
	}
	pg, err := testsupport.StartPostgres(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(pg.Container) })
	kafka, err := testsupport.StartKafka(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(kafka.Container) })

	// A free port: take one, release it, hand it to Run.
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr, ok := ln.Addr().(*net.TCPAddr)
	if !ok {
		t.Fatalf("listener address %T is not a *net.TCPAddr", ln.Addr())
	}
	_ = ln.Close()

	cfg := config.Config{
		HTTPPort: addr.Port,
		Postgres: config.Postgres{
			Host: pg.Host, Port: pg.Port, DB: testsupport.OwnerUser,
			OwnerUser: testsupport.OwnerUser, OwnerPassword: config.NewSecret(testsupport.OwnerPassword),
			AppUser: "walletrisk_app", AppPassword: config.NewSecret("app-password"),
		},
		KafkaBrokers: []string{kafka.Broker},
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- Run(ctx, cfg, discardLogger()) }()

	url := fmt.Sprintf("http://127.0.0.1:%d/readyz", addr.Port)
	var status int
	var body []byte
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			continue // not listening yet
		}
		status = resp.StatusCode
		body, _ = io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		break
	}
	if status != http.StatusOK || !strings.Contains(string(body), `"ready"`) {
		t.Errorf("GET /readyz = %d %s, want 200 ready", status, body)
	}

	cancel()
	if err := <-done; err != nil {
		t.Errorf("Run returned %v, want nil", err)
	}
}
