package store

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"syscall"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestIsTransientAndErrorCode(t *testing.T) {
	pg := func(code string) error {
		return fmt.Errorf("insert alerts: %w", &pgconn.PgError{Code: code, Message: "value 'secret' broke a rule"})
	}
	tests := []struct {
		name      string
		err       error
		transient bool
		code      string
	}{
		{"connection refused", &net.OpError{Op: "dial", Err: syscall.ECONNREFUSED}, true, "processing_failed"},
		{"connect error", &pgconn.ConnectError{}, true, "processing_failed"},
		{"deadline", fmt.Errorf("record: %w", context.DeadlineExceeded), true, "processing_failed"},
		{"connection closed mid-query", io.ErrUnexpectedEOF, true, "processing_failed"},
		{"admin shutdown 57P01", pg("57P01"), true, "processing_failed"},
		{"cannot connect now 57P03", pg("57P03"), true, "processing_failed"},
		{"connection failure 08006", pg("08006"), true, "processing_failed"},
		{"too many connections 53300", pg("53300"), true, "processing_failed"},
		{"serialization failure 40001", pg("40001"), true, "processing_failed"},
		{"deadlock 40P01", pg("40P01"), true, "processing_failed"},
		{"check violation 23514", pg("23514"), false, "constraint_violation"},
		{"unique violation 23505", pg("23505"), false, "constraint_violation"},
		{"invalid text 22P02", pg("22P02"), false, "data_exception"},
		{"insufficient privilege 42501", pg("42501"), false, "processing_failed"},
		{"plain error", errors.New("encode details"), false, "processing_failed"},
		{"cancelled", context.Canceled, false, "processing_failed"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsTransient(tt.err); got != tt.transient {
				t.Errorf("IsTransient = %t, want %t", got, tt.transient)
			}
			if got := ErrorCode(tt.err); got != tt.code {
				t.Errorf("ErrorCode = %q, want %q", got, tt.code)
			}
		})
	}
}
