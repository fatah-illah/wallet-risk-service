// Package httpserver builds the service's HTTP server: routes, request ids, access logs, metrics,
// error responses and health endpoints.
package httpserver

import (
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/fatah-illah/wallet-risk-service/internal/metrics"
)

// Server timeouts. Responses are small JSON documents, so a few seconds is enough; the limits
// stop slow or idle clients from holding connections open.
const (
	readHeaderTimeout = 5 * time.Second
	readTimeout       = 10 * time.Second
	writeTimeout      = 10 * time.Second
	idleTimeout       = 60 * time.Second
)

// routeUnmatched is the route label of a request no pattern matched.
const routeUnmatched = "unmatched"

// Options are what the server serves besides /healthz and /readyz.
type Options struct {
	Checks []ReadinessCheck
	// Routes maps a ServeMux pattern with a method, such as "GET /api/v1/alerts/{id}", to its
	// handler.
	Routes map[string]http.Handler
	// Metrics records request counts and latency, and is served on GET /metrics. Nil turns both off.
	Metrics *metrics.Metrics
}

// NewHandler returns the routed handler: request ids and access logs, recovery from panics,
// request metrics, and problem+json responses for unknown paths and methods.
func NewHandler(log *slog.Logger, opts Options) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", healthz)
	mux.Handle("GET /readyz", readyz(log, opts.Checks))
	if opts.Metrics != nil {
		mux.Handle("GET /metrics", opts.Metrics.Handler())
	}
	for pattern, h := range opts.Routes {
		mux.Handle(pattern, h)
	}
	return WithRequestID(log, route(log, mux, opts.Metrics))
}

// route serves r through mux, answering unmatched requests with problem+json (404, or 405 with
// Allow when another method matches) and a panic with a 500 problem, and records every request,
// including those, under its route pattern, never its raw path.
func route(log *slog.Logger, mux *http.ServeMux, m *metrics.Metrics) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}

		_, pattern := mux.Handler(r)
		label := pattern
		switch {
		case pattern != "":
			serveRecovering(log, mux, rec, r)
		case matchesWithGET(mux, r):
			label = routeUnmatched
			rec.Header().Set("Allow", "GET, HEAD")
			WriteProblem(rec, r, CodeMethodNotAllowed, "This resource supports GET and HEAD only")
		default:
			label = routeUnmatched
			WriteProblem(rec, r, CodeNotFound, "Resource not found")
		}

		if m != nil {
			m.HTTPRequests.WithLabelValues(label, strconv.Itoa(rec.status)).Inc()
			m.HTTPDuration.WithLabelValues(label).Observe(time.Since(start).Seconds())
		}
	})
}

// matchesWithGET reports whether r's path has a route for GET, i.e. only its method is wrong.
func matchesWithGET(mux *http.ServeMux, r *http.Request) bool {
	if r.Method == http.MethodGet {
		return false
	}
	get := r.Clone(r.Context())
	get.Method = http.MethodGet
	_, pattern := mux.Handler(get)
	return pattern != ""
}

// serveRecovering serves r, turning a panic in a handler into a logged error and a 500 problem
// instead of a dropped connection.
func serveRecovering(log *slog.Logger, next http.Handler, w http.ResponseWriter, r *http.Request) {
	defer func() {
		if v := recover(); v != nil {
			if v == http.ErrAbortHandler { //nolint:errorlint // re-panic exactly this sentinel, as net/http does
				panic(v)
			}
			log.Error("handler panic", "requestId", RequestID(r.Context()), "panic", v)
			WriteProblem(w, r, CodeInternalError, "An unexpected error occurred")
		}
	}()
	next.ServeHTTP(w, r)
}

// New returns an http.Server for addr with timeouts set. The caller runs Serve and Shutdown.
func New(addr string, log *slog.Logger, opts Options) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           NewHandler(log, opts),
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       readTimeout,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       idleTimeout,
		ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelWarn),
	}
}
