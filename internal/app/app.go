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

	"github.com/fatah-illah/wallet-risk-service/internal/config"
	"github.com/fatah-illah/wallet-risk-service/internal/httpserver"
	"github.com/fatah-illah/wallet-risk-service/internal/store"
)

// shutdownTimeout bounds the wait for in-flight requests. It is below Docker's default 10 s
// stop grace period, so the process exits on its own before it would be killed.
const shutdownTimeout = 5 * time.Second

// Run prepares the database, starts the HTTP server and blocks until ctx is cancelled, then
// shuts down gracefully. It returns nil after a clean shutdown, or the error that stopped it.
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

	// The Kafka check is added in B5.
	checks := []httpserver.ReadinessCheck{{Name: "postgres", Check: pool.Ping}}

	return serve(ctx, httpserver.New(addr, log, checks), ln, log)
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
