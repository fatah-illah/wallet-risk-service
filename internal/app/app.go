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
)

// shutdownTimeout bounds the wait for in-flight requests. It is below Docker's default 10 s
// stop grace period, so the process exits on its own before it would be killed.
const shutdownTimeout = 5 * time.Second

// Run starts the HTTP server and blocks until ctx is cancelled, then shuts down gracefully.
// It returns nil after a clean shutdown, or the error that stopped the server.
func Run(ctx context.Context, cfg config.Config, log *slog.Logger) error {
	// Readiness checks for the database (B4) and Kafka (B5) are added here.
	var checks []httpserver.ReadinessCheck

	srv := httpserver.New(cfg.HTTPAddr(), log, checks)
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", srv.Addr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", srv.Addr, err)
	}
	return serve(ctx, srv, ln, log)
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
