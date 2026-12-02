// Package event decodes and validates wallet events per docs/events.md (contract v1).
package event

import (
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"time"
)

// Event types of contract v1.
const (
	TypeTransferCompleted = "TransferCompleted"
	TypeTopUpCompleted    = "TopUpCompleted"
)

// SchemaVersion is the only schemaVersion this consumer supports.
const SchemaVersion = 1

// maxTypeLength bounds eventType, matching the processed_events.event_type column.
const maxTypeLength = 100

// Event is a validated event. Exactly one of Transfer and TopUp is set for a known type; both
// are nil for an unknown type, which is recorded and skipped (events.md, Section 4).
type Event struct {
	ID         string
	Type       string
	OccurredAt time.Time
	WalletID   string
	Transfer   *Transfer
	TopUp      *TopUp
}

// Transfer is the payload of TransferCompleted.
type Transfer struct {
	TransferID   string
	FromWalletID string
	ToWalletID   string
	Amount       int64
}

// TopUp is the payload of TopUpCompleted.
type TopUp struct {
	TopUpID  string
	WalletID string
	Amount   int64
}

// Codes of InvalidError: short, stable names for why a message is poison. They go into the DLQ
// headers, so they never contain a value from the message.
const (
	CodeInvalidJSON              = "invalid_json"
	CodeMissingField             = "missing_field"
	CodeWrongType                = "wrong_type"
	CodeInvalidValue             = "invalid_value"
	CodeWalletMismatch           = "wallet_mismatch"
	CodeUnsupportedSchemaVersion = "unsupported_schema_version"
)

// InvalidError means the message is a poison message: invalid JSON, a missing or wrongly typed
// required field, a rule of the contract broken, or an unsupported schemaVersion. Code is one of
// the Code constants; Reason names the field and the rule. Neither contains a value from the
// message, so both are safe to log and to put in DLQ headers.
type InvalidError struct {
	Code   string
	Reason string
}

func (e *InvalidError) Error() string {
	return "invalid event: " + e.Reason
}

func invalid(code, format string, args ...any) error {
	return &InvalidError{Code: code, Reason: fmt.Sprintf(format, args...)}
}

var (
	// Lower-case canonical form, as the ledger writes it (java.util.UUID.toString()).
	uuidPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
	// RFC 3339 in UTC: a Z suffix (no other offset) and 0 to 9 fractional digits (events.md,
	// "occurredAt"). Producers send milliseconds, but a serializer such as Java's Instant drops a
	// zero fraction or writes 6 or 9 digits.
	occurredAtPattern = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,9})?Z$`)
	// A JSON integer: no sign, fraction or exponent (amounts are >= 1 anyway).
	integerPattern = regexp.MustCompile(`^(0|-?[1-9][0-9]*)$`)
)

// Decode validates one Kafka record (key and value) against contract v1. Unknown fields are
// ignored. An error is always an *InvalidError.
func Decode(key, value []byte) (Event, error) {
	env, err := object(value, "value")
	if err != nil {
		return Event{}, err
	}

	// schemaVersion first: a message of another version is rejected whatever else it contains.
	version, err := integer(env, "schemaVersion")
	if err != nil {
		return Event{}, err
	}
	if version != SchemaVersion {
		return Event{}, invalid(CodeUnsupportedSchemaVersion, "schemaVersion: unsupported version")
	}

	var ev Event
	if ev.ID, err = uuidField(env, "eventId"); err != nil {
		return Event{}, err
	}
	if ev.ID[14] != '7' || !bytes.ContainsRune([]byte("89ab"), rune(ev.ID[19])) {
		return Event{}, invalid(CodeInvalidValue, "eventId: must be a UUIDv7")
	}
	if ev.Type, err = str(env, "eventType"); err != nil {
		return Event{}, err
	}
	if n := len(ev.Type); n == 0 || n > maxTypeLength {
		return Event{}, invalid(CodeInvalidValue, "eventType: must be 1 to %d bytes", maxTypeLength)
	}
	if ev.OccurredAt, err = occurredAt(env); err != nil {
		return Event{}, err
	}
	if ev.WalletID, err = uuidField(env, "walletId"); err != nil {
		return Event{}, err
	}
	if string(key) != ev.WalletID {
		return Event{}, invalid(CodeWalletMismatch, "walletId: must equal the Kafka key")
	}
	payload, err := object(env["payload"], "payload")
	if err != nil {
		return Event{}, err
	}

	switch ev.Type {
	case TypeTransferCompleted:
		ev.Transfer, err = decodeTransfer(payload, ev.WalletID)
	case TypeTopUpCompleted:
		ev.TopUp, err = decodeTopUp(payload, ev.WalletID)
	}
	if err != nil {
		return Event{}, err
	}
	return ev, nil
}

func decodeTransfer(p map[string]json.RawMessage, walletID string) (*Transfer, error) {
	var t Transfer
	var err error
	if t.TransferID, err = uuidField(p, "transferId"); err != nil {
		return nil, err
	}
	if t.FromWalletID, err = uuidField(p, "fromWalletId"); err != nil {
		return nil, err
	}
	if t.FromWalletID != walletID {
		return nil, invalid(CodeWalletMismatch, "payload.fromWalletId: must equal walletId")
	}
	if t.ToWalletID, err = uuidField(p, "toWalletId"); err != nil {
		return nil, err
	}
	if t.Amount, err = amount(p); err != nil {
		return nil, err
	}
	return &t, currency(p)
}

func decodeTopUp(p map[string]json.RawMessage, walletID string) (*TopUp, error) {
	var t TopUp
	var err error
	if t.TopUpID, err = uuidField(p, "topUpId"); err != nil {
		return nil, err
	}
	if t.WalletID, err = uuidField(p, "walletId"); err != nil {
		return nil, err
	}
	if t.WalletID != walletID {
		return nil, invalid(CodeWalletMismatch, "payload.walletId: must equal walletId")
	}
	if t.Amount, err = amount(p); err != nil {
		return nil, err
	}
	return &t, currency(p)
}

// object decodes raw as a JSON object. A missing field arrives as nil raw.
func object(raw json.RawMessage, name string) (map[string]json.RawMessage, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, invalid(CodeMissingField, "%s: required", name)
	}
	if !json.Valid(raw) {
		return nil, invalid(CodeInvalidJSON, "%s: not valid JSON", name)
	}
	var m map[string]json.RawMessage
	// Unmarshal fails for valid JSON that is not an object; null gives a nil map.
	if err := json.Unmarshal(raw, &m); err != nil || m == nil {
		return nil, invalid(CodeWrongType, "%s: must be a JSON object", name)
	}
	return m, nil
}

func str(m map[string]json.RawMessage, name string) (string, error) {
	raw, ok := m[name]
	if !ok {
		return "", invalid(CodeMissingField, "%s: required", name)
	}
	var s string
	if raw[0] != '"' || json.Unmarshal(raw, &s) != nil {
		return "", invalid(CodeWrongType, "%s: must be a string", name)
	}
	return s, nil
}

func uuidField(m map[string]json.RawMessage, name string) (string, error) {
	s, err := str(m, name)
	if err != nil {
		return "", err
	}
	if !uuidPattern.MatchString(s) {
		return "", invalid(CodeInvalidValue, "%s: must be a lower-case UUID string", name)
	}
	return s, nil
}

func integer(m map[string]json.RawMessage, name string) (int64, error) {
	raw, ok := m[name]
	if !ok {
		return 0, invalid(CodeMissingField, "%s: required", name)
	}
	if !integerPattern.Match(raw) {
		return 0, invalid(CodeWrongType, "%s: must be a JSON integer", name)
	}
	n, err := strconv.ParseInt(string(raw), 10, 64)
	if err != nil {
		return 0, invalid(CodeInvalidValue, "%s: out of the 64-bit range", name)
	}
	return n, nil
}

func amount(p map[string]json.RawMessage) (int64, error) {
	n, err := integer(p, "amount")
	if err != nil {
		return 0, err
	}
	if n < 1 {
		return 0, invalid(CodeInvalidValue, "amount: must be >= 1")
	}
	return n, nil
}

func currency(p map[string]json.RawMessage) error {
	c, err := str(p, "currency")
	if err != nil {
		return err
	}
	if c != "IDR" {
		return invalid(CodeInvalidValue, "currency: must be IDR")
	}
	return nil
}

func occurredAt(m map[string]json.RawMessage) (time.Time, error) {
	s, err := str(m, "occurredAt")
	if err != nil {
		return time.Time{}, err
	}
	if !occurredAtPattern.MatchString(s) {
		return time.Time{}, invalid(CodeInvalidValue, "occurredAt: must be RFC 3339 UTC ending in Z with 0 to 9 fractional digits, like 2026-12-02T08:15:30.123Z")
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, invalid(CodeInvalidValue, "occurredAt: not a valid date and time")
	}
	// Truncated to microseconds, PostgreSQL's timestamptz precision, so the stored value and
	// the value the rules see are the same. Truncation never moves a time into the next unit.
	return t.Truncate(time.Microsecond), nil
}
