// Package app runs the service until its context is cancelled.
package app

import (
	"context"
	"log/slog"
)

// Run starts the service and blocks until ctx is cancelled, then shuts down.
// It returns nil after a clean shutdown.
func Run(ctx context.Context, log *slog.Logger) error {
	log.Info("service started")
	<-ctx.Done()
	log.Info("service stopped")
	return nil
}
