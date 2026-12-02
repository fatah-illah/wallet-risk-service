package config

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
)

const redacted = "[REDACTED]"

// Secret holds a value that must never appear in logs or formatted output, such as a password
// or a DSN that contains one. Every formatting path (fmt verbs, String, slog, JSON) prints
// [REDACTED]. The value is read only through Reveal, at the point where it is used.
type Secret struct {
	value string
}

// NewSecret wraps value as a Secret.
func NewSecret(value string) Secret {
	return Secret{value: value}
}

// Reveal returns the secret value. Call it only where the value is handed to its consumer
// (e.g. the database driver), never to build log or error text.
func (s Secret) Reveal() string {
	return s.value
}

// String implements fmt.Stringer.
func (s Secret) String() string {
	return redacted
}

// Format implements fmt.Formatter, so every verb (%v, %+v, %#v, %s, %q, %x, %d, ...) prints
// [REDACTED]. Without it, fmt would print the unexported field for %#v and bad verbs.
func (s Secret) Format(f fmt.State, _ rune) {
	_, _ = io.WriteString(f, redacted)
}

// LogValue implements slog.LogValuer.
func (s Secret) LogValue() slog.Value {
	return slog.StringValue(redacted)
}

// MarshalJSON implements json.Marshaler. slog's JSON handler marshals structs that contain a
// Secret with encoding/json, which would otherwise ignore the unexported field silently; this
// makes the redaction explicit.
func (s Secret) MarshalJSON() ([]byte, error) {
	return json.Marshal(redacted)
}
