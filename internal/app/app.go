// Package app runs the service until its context is cancelled.
package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/fatah-illah/wallet-risk-service/internal/api"
	"github.com/fatah-illah/wallet-risk-service/internal/config"
	"github.com/fatah-illah/wallet-risk-service/internal/consumer"
	"github.com/fatah-illah/wallet-risk-service/internal/httpserver"
	"github.com/fatah-illah/wallet-risk-service/internal/metrics"
	"github.com/fatah-illah/wallet-risk-service/internal/store"
)

// shutdownTimeout bounds the wait for in-flight requests. It is below Docker's default 10 s
// stop grace period, so the process exits on its own before it would be killed.
const shutdownTimeout = 5 * time.Second

// pruneInterval is how often wallet_activity is pruned (docs/PLAN.md, "Rule history").
const pruneInterval = time.Hour

// Run prepares the database, starts the consumer and the HTTP server, and blocks until ctx is
// cancelled or either of them fails; then it stops both gracefully. It returns nil after a clean
// shutdown, or the errors that stopped it.
func Run(ctx context.Context, cfg config.Config, log *slog.Logger) error {
	// Take the port first, so a port conflict fails before any database work.
	addr := cfg.HTTPAddr()
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", addr, err)
	}

	pool, err := store.Open(ctx, cfg.Postgres, log)
	if err != nil {
		_ = ln.Close()
		return fmt.Errorf("database: %w", err)
	}
	defer pool.Close()

	m := metrics.New(true)
	events := store.NewEvents(pool, cfg.Rules)
	cons, err := consumer.New(consumer.Config{
		Brokers:  cfg.KafkaBrokers,
		Topic:    consumer.Topic,
		DLQTopic: consumer.DLQTopic,
		Group:    consumer.Group,
	}, events, m, log)
	if err != nil {
		_ = ln.Close()
		return err
	}

	checks := []httpserver.ReadinessCheck{
		{Name: "postgres", Check: pool.Ping},
		{Name: "kafka", Check: cons.Ping},
		// Not ready while any partition is paused for a database or DLQ outage.
		{Name: "consumer", Check: cons.Ready},
	}

	// Either part stopping stops the other. Record failures never stop the consumer (it retries or
	// dead-letters them); it returns an error only if its Kafka client fails for good.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	pruned := make(chan struct{})
	go func() {
		defer close(pruned)
		events.RunPruner(ctx, cfg.ActivityRetention, pruneInterval, log)
	}()
	defer func() { cancel(); <-pruned }()

	consumerErr := make(chan error, 1)
	go func() {
		err := cons.Run(ctx)
		if err != nil {
			log.Error("consumer stopped", "error", err)
		}
		consumerErr <- err
		cancel()
	}()

	srv := httpserver.New(addr, log, httpserver.Options{
		Checks:  checks,
		Routes:  api.Routes(store.NewAlerts(pool), log),
		Metrics: m,
	})
	serveErr := serve(ctx, srv, ln, log)
	cancel()
	if err := <-consumerErr; err != nil {
		return errors.Join(fmt.Errorf("consumer: %w", err), serveErr)
	}
	return serveErr
}

func serve(ctx context.Context, srv *http.Server, ln net.Listener, log *slog.Logger) error {
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()
	log.Info("service started", "addr", ln.Addr().String())

	select {
	case err := <-serveErr:
		return fmt.Errorf("http server: %w", err)
	case <-ctx.Done():
	}

	log.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("http server shutdown: %w", err)
	}
	if err := <-serveErr; !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("http server: %w", err)
	}
	log.Info("service stopped")
	return nil
}
