package app

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"
)

func TestRunReturnsNilWhenContextIsCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	log := slog.New(slog.NewJSONHandler(io.Discard, nil))

	done := make(chan error, 1)
	go func() { done <- Run(ctx, log) }()

	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run returned %v, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after the context was cancelled")
	}
}
