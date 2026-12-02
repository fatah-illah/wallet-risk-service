package store

import (
	"context"
	"errors"
	"io"
	"net"

	"github.com/jackc/pgx/v5/pgconn"
)

// IsTransient reports whether err is an infrastructure failure: the database could not be
// reached or did not answer in time, or failed in a way a later attempt can succeed (shutdown,
// overload, serialization failure, deadlock). Such errors are retried indefinitely and never
// dead-lettered. Any other error is a processing error, but the caller also checks Ping: a
// processing error while the database is unreachable is treated as infrastructure too.
func IsTransient(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		pgconn.Timeout(err) {
		return true
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code[:2] {
		case "08", // connection exception
			"53", // insufficient resources
			"57", // operator intervention: admin shutdown, crash shutdown, cannot connect now
			"58": // system error (I/O)
			return true
		case "40": // serialization failure, deadlock
			return true
		}
		return false
	}
	var connectErr *pgconn.ConnectError
	var netErr net.Error
	return errors.As(err, &connectErr) || errors.As(err, &netErr)
}

// ErrorCode is a short, stable name for a processing error, for the DLQ headers. It never
// contains the error's text, which can quote values or internals.
func ErrorCode(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code[:2] {
		case "22":
			return "data_exception"
		case "23":
			return "constraint_violation"
		}
	}
	return "processing_failed"
}

// Ping reports whether the database answers. The consumer uses it to tell a processing error
// from an outage.
func (e *Events) Ping(ctx context.Context) error {
	return e.pool.Ping(ctx)
}
