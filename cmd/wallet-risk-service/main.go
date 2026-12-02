// Command wallet-risk-service consumes wallet events and stores risk alerts.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/fatah-illah/wallet-risk-service/internal/app"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := app.Run(ctx, log); err != nil {
		log.Error("service failed", "error", err)
		stop()
		os.Exit(1)
	}
}
