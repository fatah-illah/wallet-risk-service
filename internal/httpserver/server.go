// Package httpserver builds the service's HTTP server: routes, request ids, access logs and
// health endpoints.
package httpserver

import (
	"log/slog"
	"net/http"
	"time"
)

// Server timeouts. Responses are small JSON documents, so a few seconds is enough; the limits
// stop slow or idle clients from holding connections open.
const (
	readHeaderTimeout = 5 * time.Second
	readTimeout       = 10 * time.Second
	writeTimeout      = 10 * time.Second
	idleTimeout       = 60 * time.Second
)

// NewHandler returns the routed handler with the request-id middleware applied.
func NewHandler(log *slog.Logger, checks []ReadinessCheck) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", healthz)
	mux.Handle("GET /readyz", readyz(log, checks))
	return WithRequestID(log, mux)
}

// New returns an http.Server for addr with timeouts set. The caller runs Serve and Shutdown.
func New(addr string, log *slog.Logger, checks []ReadinessCheck) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           NewHandler(log, checks),
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       readTimeout,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       idleTimeout,
		ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelWarn),
	}
}
