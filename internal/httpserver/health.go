package httpserver

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"sync"
	"time"
)

// checkTimeout bounds each readiness check, so a hanging dependency makes /readyz fail
// instead of hanging the probe.
const checkTimeout = 2 * time.Second

// ReadinessCheck is one dependency /readyz checks (the database, Kafka, the consumer). Check
// returns nil when the dependency is usable. Its error is logged, never sent to the caller.
type ReadinessCheck struct {
	Name  string
	Check func(ctx context.Context) error
}

type healthResponse struct {
	Status  string   `json:"status"`
	Failing []string `json:"failing,omitempty"`
}

// healthz reports liveness: 200 while the process can serve HTTP.
func healthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, healthResponse{Status: "ok"})
}

// readyz runs every check concurrently and returns 200 if all pass, otherwise 503 with the
// names of the failing checks in registration order.
func readyz(log *slog.Logger, checks []ReadinessCheck) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		errs := make([]error, len(checks))
		var wg sync.WaitGroup
		for i, c := range checks {
			wg.Go(func() {
				ctx, cancel := context.WithTimeout(r.Context(), checkTimeout)
				defer cancel()
				errs[i] = c.Check(ctx)
			})
		}
		wg.Wait()

		var failing []string
		for i, err := range errs {
			if err != nil {
				failing = append(failing, checks[i].Name)
				log.LogAttrs(r.Context(), slog.LevelWarn, "readiness check failed",
					slog.String("requestId", RequestID(r.Context())),
					slog.String("check", checks[i].Name),
					slog.String("error", err.Error()),
				)
			}
		}
		if len(failing) > 0 {
			writeJSON(w, http.StatusServiceUnavailable, healthResponse{Status: "not ready", Failing: failing})
			return
		}
		writeJSON(w, http.StatusOK, healthResponse{Status: "ready"})
	}
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}
