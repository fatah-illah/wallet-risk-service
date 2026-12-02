// Command wallet-risk-service consumes wallet events and stores risk alerts.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/fatah-illah/wallet-risk-service/internal/app"
	"github.com/fatah-illah/wallet-risk-service/internal/config"
)

func main() {
	os.Exit(run())
}

func run() int {
	cfg, err := config.Load(os.LookupEnv)
	if err != nil {
		// The level is not known yet; log the config error at the default level.
		slog.New(slog.NewJSONHandler(os.Stdout, nil)).Error("startup failed", "error", err)
		return 1
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel}))
	log.Info("configuration loaded", "config", cfg)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := app.Run(ctx, cfg, log); err != nil {
		log.Error("service failed", "error", err)
		return 1
	}
	return 0
}
