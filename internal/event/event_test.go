package event

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"
)

// The two examples of docs/events.md, Section 3.
const (
	walletID = "01a1f3e0-5a2c-7d41-8b6e-3c9f0a7d2e55"

	transferJSON = `{
  "eventId": "01a235d2-b14b-7b19-8d3a-c47e02f9165b",
  "eventType": "TransferCompleted",
  "schemaVersion": 1,
  "occurredAt": "2026-12-02T08:15:30.098Z",
  "walletId": "01a1f3e0-5a2c-7d41-8b6e-3c9f0a7d2e55",
  "payload": {
    "transferId": "01a235d2-b132-7a64-b0c7-2e8f41d9a6c3",
    "fromWalletId": "01a1f3e0-5a2c-7d41-8b6e-3c9f0a7d2e55",
    "toWalletId": "01a20b7c-93d1-7e08-9f24-58a1c6e0b3d7",
    "amount": 12500000,
    "currency": "IDR"
  }
}`

	topUpJSON = `{
  "eventId": "01a235cd-b12b-7f02-a4d8-91e6c3b05a7f",
  "eventType": "TopUpCompleted",
  "schemaVersion": 1,
  "occurredAt": "2026-12-02T08:10:02.395Z",
  "walletId": "01a1f3e0-5a2c-7d41-8b6e-3c9f0a7d2e55",
  "payload": {
    "topUpId": "01a235cd-b11b-7c3e-9a51-6f0d2b7e4c18",
    "walletId": "01a1f3e0-5a2c-7d41-8b6e-3c9f0a7d2e55",
    "amount": 15000000,
    "currency": "IDR"
  }
}`
)

// with returns base with one field set (or removed, for a nil value), at a dotted path such as
// "payload.amount". The value is raw JSON.
func with(t *testing.T, base, path string, raw *string) []byte {
	t.Helper()
	var root map[string]any
	if err := json.Unmarshal([]byte(base), &root); err != nil {
		t.Fatal(err)
	}
	m := root
	keys := strings.Split(path, ".")
	for _, k := range keys[:len(keys)-1] {
		next, ok := m[k].(map[string]any)
		if !ok {
			t.Fatalf("%s is not an object in the base event", k)
		}
		m = next
	}
	last := keys[len(keys)-1]
	if raw == nil {
		delete(m, last)
	} else {
		m[last] = json.RawMessage(*raw)
	}
	out, err := json.Marshal(root)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func ptr(s string) *string { return &s }

func mustTime(t *testing.T, s string) time.Time {
	t.Helper()
	ts, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		t.Fatal(err)
	}
	return ts
}

func TestDecodeValid(t *testing.T) {
	tests := []struct {
		name  string
		value []byte
		want  Event
	}{
		{
			name:  "TransferCompleted from events.md",
			value: []byte(transferJSON),
			want: Event{
				ID: "01a235d2-b14b-7b19-8d3a-c47e02f9165b", Type: TypeTransferCompleted,
				OccurredAt: mustTime(t, "2026-12-02T08:15:30.098Z"), WalletID: walletID,
				Transfer: &Transfer{
					TransferID:   "01a235d2-b132-7a64-b0c7-2e8f41d9a6c3",
					FromWalletID: walletID,
					ToWalletID:   "01a20b7c-93d1-7e08-9f24-58a1c6e0b3d7",
					Amount:       12500000,
				},
			},
		},
		{
			name:  "TopUpCompleted from events.md",
			value: []byte(topUpJSON),
			want: Event{
				ID: "01a235cd-b12b-7f02-a4d8-91e6c3b05a7f", Type: TypeTopUpCompleted,
				OccurredAt: mustTime(t, "2026-12-02T08:10:02.395Z"), WalletID: walletID,
				TopUp: &TopUp{
					TopUpID:  "01a235cd-b11b-7c3e-9a51-6f0d2b7e4c18",
					WalletID: walletID,
					Amount:   15000000,
				},
			},
		},
		{
			name:  "unknown fields are ignored",
			value: with(t, string(with(t, topUpJSON, "traceId", ptr(`"abc"`))), "payload.note", ptr(`{"x": [1]}`)),
			want: Event{
				ID: "01a235cd-b12b-7f02-a4d8-91e6c3b05a7f", Type: TypeTopUpCompleted,
				OccurredAt: mustTime(t, "2026-12-02T08:10:02.395Z"), WalletID: walletID,
				TopUp: &TopUp{TopUpID: "01a235cd-b11b-7c3e-9a51-6f0d2b7e4c18", WalletID: walletID, Amount: 15000000},
			},
		},
		{
			name:  "unknown type: envelope only, payload not read",
			value: with(t, string(with(t, transferJSON, "eventType", ptr(`"WalletFrozen"`))), "payload", ptr(`{}`)),
			want: Event{
				ID: "01a235d2-b14b-7b19-8d3a-c47e02f9165b", Type: "WalletFrozen",
				OccurredAt: mustTime(t, "2026-12-02T08:15:30.098Z"), WalletID: walletID,
			},
		},
		{
			name:  "amount 1 is the minimum",
			value: with(t, topUpJSON, "payload.amount", ptr(`1`)),
			want: Event{
				ID: "01a235cd-b12b-7f02-a4d8-91e6c3b05a7f", Type: TypeTopUpCompleted,
				OccurredAt: mustTime(t, "2026-12-02T08:10:02.395Z"), WalletID: walletID,
				TopUp: &TopUp{TopUpID: "01a235cd-b11b-7c3e-9a51-6f0d2b7e4c18", WalletID: walletID, Amount: 1},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Decode([]byte(walletID), tt.value)
			if err != nil {
				t.Fatalf("Decode: %v", err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("Decode =\n%+v\nwant\n%+v", got, tt.want)
			}
		})
	}
}

func TestDecodeInvalid(t *testing.T) {
	tests := []struct {
		name  string
		key   string
		value []byte
		// wantField is the field the reason must name.
		wantField string
	}{
		{"not JSON", walletID, []byte(`{"eventId":`), "value"},
		{"empty value", walletID, nil, "value"},
		{"JSON array", walletID, []byte(`[1]`), "value"},
		{"JSON null", walletID, []byte(`null`), "value"},

		{"schemaVersion missing", walletID, with(t, transferJSON, "schemaVersion", nil), "schemaVersion"},
		{"schemaVersion 2", walletID, with(t, transferJSON, "schemaVersion", ptr(`2`)), "schemaVersion"},
		{"schemaVersion 2 with an unknown type", walletID, with(t, string(with(t, transferJSON, "schemaVersion", ptr(`2`))), "eventType", ptr(`"X"`)), "schemaVersion"},
		{"schemaVersion as string", walletID, with(t, transferJSON, "schemaVersion", ptr(`"1"`)), "schemaVersion"},
		{"schemaVersion as 1.0", walletID, with(t, transferJSON, "schemaVersion", ptr(`1.0`)), "schemaVersion"},

		{"eventId missing", walletID, with(t, transferJSON, "eventId", nil), "eventId"},
		{"eventId null", walletID, with(t, transferJSON, "eventId", ptr(`null`)), "eventId"},
		{"eventId not a UUID", walletID, with(t, transferJSON, "eventId", ptr(`"evt-1"`)), "eventId"},
		{"eventId upper case", walletID, with(t, transferJSON, "eventId", ptr(`"01A235D2-B14B-7B19-8D3A-C47E02F9165B"`)), "eventId"},
		{"eventId UUIDv4", walletID, with(t, transferJSON, "eventId", ptr(`"3f2b8c1e-4d5a-4b6c-9d7e-8f9a0b1c2d3e"`)), "eventId"},
		{"eventId wrong variant", walletID, with(t, transferJSON, "eventId", ptr(`"01a235d2-b14b-7b19-cd3a-c47e02f9165b"`)), "eventId"},

		{"eventType missing", walletID, with(t, transferJSON, "eventType", nil), "eventType"},
		{"eventType number", walletID, with(t, transferJSON, "eventType", ptr(`7`)), "eventType"},
		{"eventType empty", walletID, with(t, transferJSON, "eventType", ptr(`""`)), "eventType"},
		{"eventType over 100 bytes", walletID, with(t, transferJSON, "eventType", ptr(`"`+strings.Repeat("A", 101)+`"`)), "eventType"},

		{"occurredAt missing", walletID, with(t, transferJSON, "occurredAt", nil), "occurredAt"},
		{"occurredAt with +07:00 offset", walletID, with(t, transferJSON, "occurredAt", ptr(`"2026-12-02T15:15:30.098+07:00"`)), "occurredAt"},
		{"occurredAt with a dot but no digits", walletID, with(t, transferJSON, "occurredAt", ptr(`"2026-12-02T08:15:30.Z"`)), "occurredAt"},
		{"occurredAt with 10 fractional digits", walletID, with(t, transferJSON, "occurredAt", ptr(`"2026-12-02T08:15:30.0981234567Z"`)), "occurredAt"},
		{"occurredAt with lower-case z", walletID, with(t, transferJSON, "occurredAt", ptr(`"2026-12-02T08:15:30.098z"`)), "occurredAt"},
		{"occurredAt with +00:00 instead of Z", walletID, with(t, transferJSON, "occurredAt", ptr(`"2026-12-02T08:15:30.098+00:00"`)), "occurredAt"},
		{"occurredAt without time zone", walletID, with(t, transferJSON, "occurredAt", ptr(`"2026-12-02T08:15:30.098"`)), "occurredAt"},
		{"occurredAt hour 24", walletID, with(t, transferJSON, "occurredAt", ptr(`"2026-12-02T24:15:30Z"`)), "occurredAt"},
		{"occurredAt impossible date", walletID, with(t, transferJSON, "occurredAt", ptr(`"2026-02-30T08:15:30.098Z"`)), "occurredAt"},
		{"occurredAt epoch number", walletID, with(t, transferJSON, "occurredAt", ptr(`1764663330098`)), "occurredAt"},

		{"walletId missing", walletID, with(t, transferJSON, "walletId", nil), "walletId"},
		{"key differs from walletId", "01a20b7c-93d1-7e08-9f24-58a1c6e0b3d7", []byte(transferJSON), "walletId"},
		{"key missing", "", []byte(transferJSON), "walletId"},

		{"payload missing", walletID, with(t, transferJSON, "payload", nil), "payload"},
		{"payload a string", walletID, with(t, transferJSON, "payload", ptr(`"x"`)), "payload"},
		{"payload null for an unknown type", walletID, with(t, string(with(t, transferJSON, "eventType", ptr(`"X"`))), "payload", ptr(`null`)), "payload"},

		{"transferId missing", walletID, with(t, transferJSON, "payload.transferId", nil), "transferId"},
		{"fromWalletId differs from walletId", walletID, with(t, transferJSON, "payload.fromWalletId", ptr(`"01a20b7c-93d1-7e08-9f24-58a1c6e0b3d7"`)), "fromWalletId"},
		{"toWalletId missing", walletID, with(t, transferJSON, "payload.toWalletId", nil), "toWalletId"},
		{"topUpId missing", walletID, with(t, topUpJSON, "payload.topUpId", nil), "topUpId"},
		{"top-up payload walletId differs", walletID, with(t, topUpJSON, "payload.walletId", ptr(`"01a20b7c-93d1-7e08-9f24-58a1c6e0b3d7"`)), "walletId"},

		{"amount missing", walletID, with(t, transferJSON, "payload.amount", nil), "amount"},
		{"amount 0", walletID, with(t, transferJSON, "payload.amount", ptr(`0`)), "amount"},
		{"amount negative", walletID, with(t, topUpJSON, "payload.amount", ptr(`-5`)), "amount"},
		{"amount decimal", walletID, with(t, transferJSON, "payload.amount", ptr(`12500000.0`)), "amount"},
		{"amount exponent", walletID, with(t, transferJSON, "payload.amount", ptr(`1.25e7`)), "amount"},
		{"amount string", walletID, with(t, transferJSON, "payload.amount", ptr(`"12500000"`)), "amount"},
		{"amount beyond int64", walletID, with(t, transferJSON, "payload.amount", ptr(`9223372036854775808`)), "amount"},

		{"currency missing", walletID, with(t, transferJSON, "payload.currency", nil), "currency"},
		{"currency USD", walletID, with(t, topUpJSON, "payload.currency", ptr(`"USD"`)), "currency"},
		{"currency lower case", walletID, with(t, topUpJSON, "payload.currency", ptr(`"idr"`)), "currency"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Decode([]byte(tt.key), tt.value)
			var ie *InvalidError
			if !errors.As(err, &ie) {
				t.Fatalf("Decode = %v, want an *InvalidError", err)
			}
			if !strings.Contains(ie.Reason, tt.wantField) {
				t.Errorf("reason %q does not name %s", ie.Reason, tt.wantField)
			}
		})
	}
}

func TestDecodeOccurredAtPrecision(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want time.Time
	}{
		{"no fraction", "2026-12-02T08:15:30Z", time.Date(2026, 12, 2, 8, 15, 30, 0, time.UTC)},
		{"1 digit", "2026-12-02T08:15:30.5Z", time.Date(2026, 12, 2, 8, 15, 30, 500_000_000, time.UTC)},
		{"3 digits", "2026-12-02T08:15:30.098Z", time.Date(2026, 12, 2, 8, 15, 30, 98_000_000, time.UTC)},
		{"6 digits", "2026-12-02T08:15:30.098765Z", time.Date(2026, 12, 2, 8, 15, 30, 98_765_000, time.UTC)},
		// Nanoseconds are truncated to microseconds, never rounded up.
		{"9 digits", "2026-12-02T08:15:30.098765999Z", time.Date(2026, 12, 2, 8, 15, 30, 98_765_000, time.UTC)},
		{"9 digits at the end of a second", "2026-12-02T08:15:30.999999999Z", time.Date(2026, 12, 2, 8, 15, 30, 999_999_000, time.UTC)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ev, err := Decode([]byte(walletID), with(t, transferJSON, "occurredAt", ptr(`"`+tt.in+`"`)))
			if err != nil {
				t.Fatalf("Decode: %v", err)
			}
			if !ev.OccurredAt.Equal(tt.want) {
				t.Errorf("OccurredAt = %s, want %s", ev.OccurredAt.Format(time.RFC3339Nano), tt.want.Format(time.RFC3339Nano))
			}
			if ev.OccurredAt.Location() != time.UTC {
				t.Errorf("OccurredAt location = %s, want UTC", ev.OccurredAt.Location())
			}
		})
	}
}

// The reason is logged, so it must not quote the message's values.
func TestInvalidReasonNeverQuotesTheValue(t *testing.T) {
	const marker = "Budi Santoso"
	for _, field := range []string{"eventId", "eventType", "occurredAt", "walletId", "payload.transferId", "payload.currency", "payload.amount"} {
		value := with(t, transferJSON, field, ptr(`"`+marker+`"`))
		_, err := Decode([]byte(walletID), value)
		if err == nil {
			// eventType "Budi Santoso" is a valid unknown type; nothing is logged as a reason.
			continue
		}
		if strings.Contains(err.Error(), marker) {
			t.Errorf("%s: reason quotes the value: %v", field, err)
		}
	}
}

func TestInvalidCodes(t *testing.T) {
	tests := []struct {
		name  string
		key   string
		value []byte
		want  string
	}{
		{"not JSON", walletID, []byte(`{"eventId":`), CodeInvalidJSON},
		{"array", walletID, []byte(`[1]`), CodeWrongType},
		{"payload missing", walletID, with(t, transferJSON, "payload", nil), CodeMissingField},
		{"eventId missing", walletID, with(t, transferJSON, "eventId", nil), CodeMissingField},
		{"amount as string", walletID, with(t, transferJSON, "payload.amount", ptr(`"1"`)), CodeWrongType},
		{"eventType number", walletID, with(t, transferJSON, "eventType", ptr(`7`)), CodeWrongType},
		{"amount 0", walletID, with(t, transferJSON, "payload.amount", ptr(`0`)), CodeInvalidValue},
		{"currency USD", walletID, with(t, transferJSON, "payload.currency", ptr(`"USD"`)), CodeInvalidValue},
		{"occurredAt with offset", walletID, with(t, transferJSON, "occurredAt", ptr(`"2026-12-02T15:15:30.098+07:00"`)), CodeInvalidValue},
		{"key differs", "01a20b7c-93d1-7e08-9f24-58a1c6e0b3d7", []byte(transferJSON), CodeWalletMismatch},
		{"fromWalletId differs", walletID, with(t, transferJSON, "payload.fromWalletId", ptr(`"01a20b7c-93d1-7e08-9f24-58a1c6e0b3d7"`)), CodeWalletMismatch},
		{"schemaVersion 2", walletID, with(t, transferJSON, "schemaVersion", ptr(`2`)), CodeUnsupportedSchemaVersion},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Decode([]byte(tt.key), tt.value)
			var ie *InvalidError
			if !errors.As(err, &ie) {
				t.Fatalf("Decode = %v, want an *InvalidError", err)
			}
			if ie.Code != tt.want {
				t.Errorf("code = %q, want %q", ie.Code, tt.want)
			}
		})
	}
}
