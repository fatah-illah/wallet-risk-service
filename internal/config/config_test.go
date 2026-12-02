package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/fatah-illah/wallet-risk-service/internal/rules"
)

// Test fixtures, not real credentials.
const (
	ownerPassword = "owner-Pw-7f3a" //nolint:gosec // G101: test fixture
	appPassword   = "app-Pw-91c2"   //nolint:gosec // G101: test fixture
)

// env returns a lookup over the given variables plus the required passwords.
func env(overrides map[string]string) LookupFunc {
	vars := map[string]string{
		"POSTGRES_PASSWORD":     ownerPassword,
		"POSTGRES_APP_PASSWORD": appPassword,
	}
	for k, v := range overrides {
		vars[k] = v
	}
	return func(key string) (string, bool) {
		v, ok := vars[key]
		return v, ok
	}
}

func TestLoadValid(t *testing.T) {
	tests := []struct {
		name string
		env  map[string]string
		want Config
	}{
		{
			name: "defaults",
			env:  nil,
			want: Config{
				HTTPPort: 8081,
				LogLevel: slog.LevelInfo,
				Postgres: Postgres{
					Host: "localhost", Port: 5432, DB: "walletrisk",
					OwnerUser: "walletrisk", OwnerPassword: NewSecret(ownerPassword),
					AppUser: "walletrisk_app", AppPassword: NewSecret(appPassword),
				},
				KafkaBrokers:      []string{"localhost:9092"},
				Rules:             rules.DefaultConfig(),
				ActivityRetention: 24 * time.Hour,
			},
		},
		{
			name: "every variable set",
			env: map[string]string{
				"HTTP_PORT":         "9000",
				"LOG_LEVEL":         "DEBUG",
				"POSTGRES_HOST":     "db",
				"POSTGRES_PORT":     "6543",
				"POSTGRES_DB":       "risk",
				"POSTGRES_USER":     "owner",
				"POSTGRES_APP_USER": "app",
				"KAFKA_BROKERS":     "kafka-1:9092, kafka-2:19092",

				"RULE_LARGE_TRANSFER_MIN_AMOUNT": "5000000",
				"RULE_VELOCITY_MIN_TRANSFERS":    "3",
				"RULE_VELOCITY_WINDOW":           "90s",
				"RULE_TOPUP_DRAIN_PERCENT":       "100",
				"RULE_TOPUP_DRAIN_WINDOW":        "1h",
				"ACTIVITY_RETENTION":             "1h",
			},
			want: Config{
				HTTPPort: 9000,
				LogLevel: slog.LevelDebug,
				Postgres: Postgres{
					Host: "db", Port: 6543, DB: "risk",
					OwnerUser: "owner", OwnerPassword: NewSecret(ownerPassword),
					AppUser: "app", AppPassword: NewSecret(appPassword),
				},
				KafkaBrokers: []string{"kafka-1:9092", "kafka-2:19092"},
				Rules: rules.Config{
					LargeTransferMinAmount: 5_000_000,
					VelocityMinTransfers:   3,
					VelocityWindow:         90 * time.Second,
					DrainPercent:           100,
					DrainWindow:            time.Hour,
				},
				// Equal to the longest window is allowed.
				ActivityRetention: time.Hour,
			},
		},
		{
			name: "blank optional variables use defaults",
			env:  map[string]string{"HTTP_PORT": "", "LOG_LEVEL": "  ", "POSTGRES_HOST": ""},
			want: Config{
				HTTPPort: 8081,
				LogLevel: slog.LevelInfo,
				Postgres: Postgres{
					Host: "localhost", Port: 5432, DB: "walletrisk",
					OwnerUser: "walletrisk", OwnerPassword: NewSecret(ownerPassword),
					AppUser: "walletrisk_app", AppPassword: NewSecret(appPassword),
				},
				KafkaBrokers:      []string{"localhost:9092"},
				Rules:             rules.DefaultConfig(),
				ActivityRetention: 24 * time.Hour,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Load(env(tt.env))
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("Load = %#v, want %#v (secrets compared by value: %t, %t)", got, tt.want,
					got.Postgres.OwnerPassword.Reveal() == tt.want.Postgres.OwnerPassword.Reveal(),
					got.Postgres.AppPassword.Reveal() == tt.want.Postgres.AppPassword.Reveal())
			}
		})
	}
}

func TestLoadInvalid(t *testing.T) {
	tests := []struct {
		name string
		env  map[string]string
		// wantVars are the variable names the error must name.
		wantVars []string
		// leaked are values that must not appear in the error.
		leaked []string
	}{
		{
			name:     "owner password missing",
			env:      map[string]string{"POSTGRES_PASSWORD": ""},
			wantVars: []string{"POSTGRES_PASSWORD"},
			leaked:   []string{appPassword},
		},
		{
			name:     "app password blank",
			env:      map[string]string{"POSTGRES_APP_PASSWORD": "   "},
			wantVars: []string{"POSTGRES_APP_PASSWORD"},
			leaked:   []string{ownerPassword},
		},
		{
			name:     "both passwords missing are reported together",
			env:      map[string]string{"POSTGRES_PASSWORD": "", "POSTGRES_APP_PASSWORD": ""},
			wantVars: []string{"POSTGRES_PASSWORD", "POSTGRES_APP_PASSWORD"},
		},
		{
			name:     "HTTP_PORT not a number",
			env:      map[string]string{"HTTP_PORT": "80a81"},
			wantVars: []string{"HTTP_PORT"},
			leaked:   []string{"80a81", ownerPassword, appPassword},
		},
		{
			name:     "POSTGRES_PORT out of range",
			env:      map[string]string{"POSTGRES_PORT": "70000"},
			wantVars: []string{"POSTGRES_PORT"},
			leaked:   []string{"70000"},
		},
		{
			name:     "HTTP_PORT zero",
			env:      map[string]string{"HTTP_PORT": "0"},
			wantVars: []string{"HTTP_PORT"},
		},
		{
			name:     "unknown LOG_LEVEL",
			env:      map[string]string{"LOG_LEVEL": "verbose"},
			wantVars: []string{"LOG_LEVEL"},
			leaked:   []string{"verbose"},
		},
		{
			name:     "app password equals owner password",
			env:      map[string]string{"POSTGRES_APP_PASSWORD": ownerPassword},
			wantVars: []string{"POSTGRES_APP_PASSWORD"},
			leaked:   []string{ownerPassword},
		},
		{
			name:     "app role name with upper case and quote",
			env:      map[string]string{"POSTGRES_APP_USER": `App"x`},
			wantVars: []string{"POSTGRES_APP_USER"},
			leaked:   []string{`App"x`},
		},
		{
			name:     "owner role name longer than 63 bytes",
			env:      map[string]string{"POSTGRES_USER": strings.Repeat("a", 64)},
			wantVars: []string{"POSTGRES_USER"},
		},
		{
			name:     "KAFKA_BROKERS without a port",
			env:      map[string]string{"KAFKA_BROKERS": "kafka:9092,kafka"},
			wantVars: []string{"KAFKA_BROKERS"},
			leaked:   []string{"kafka:9092"},
		},
		{
			name:     "KAFKA_BROKERS with an empty entry",
			env:      map[string]string{"KAFKA_BROKERS": "kafka:9092,,"},
			wantVars: []string{"KAFKA_BROKERS"},
		},
		{
			name:     "KAFKA_BROKERS port out of range",
			env:      map[string]string{"KAFKA_BROKERS": "kafka:99999"},
			wantVars: []string{"KAFKA_BROKERS"},
		},
		{
			name:     "large-transfer threshold 0",
			env:      map[string]string{"RULE_LARGE_TRANSFER_MIN_AMOUNT": "0"},
			wantVars: []string{"RULE_LARGE_TRANSFER_MIN_AMOUNT"},
		},
		{
			name:     "large-transfer threshold as a decimal",
			env:      map[string]string{"RULE_LARGE_TRANSFER_MIN_AMOUNT": "1e7"},
			wantVars: []string{"RULE_LARGE_TRANSFER_MIN_AMOUNT"},
			leaked:   []string{"1e7"},
		},
		{
			name:     "velocity count 1",
			env:      map[string]string{"RULE_VELOCITY_MIN_TRANSFERS": "1"},
			wantVars: []string{"RULE_VELOCITY_MIN_TRANSFERS"},
		},
		{
			name:     "velocity count over 50",
			env:      map[string]string{"RULE_VELOCITY_MIN_TRANSFERS": "51"},
			wantVars: []string{"RULE_VELOCITY_MIN_TRANSFERS"},
		},
		{
			name:     "velocity window without a unit",
			env:      map[string]string{"RULE_VELOCITY_WINDOW": "600"},
			wantVars: []string{"RULE_VELOCITY_WINDOW"},
		},
		{
			name:     "drain window negative",
			env:      map[string]string{"RULE_TOPUP_DRAIN_WINDOW": "-15m"},
			wantVars: []string{"RULE_TOPUP_DRAIN_WINDOW"},
			leaked:   []string{"-15m"},
		},
		{
			name:     "drain percent over 100",
			env:      map[string]string{"RULE_TOPUP_DRAIN_PERCENT": "101"},
			wantVars: []string{"RULE_TOPUP_DRAIN_PERCENT"},
		},
		{
			name:     "drain percent 0",
			env:      map[string]string{"RULE_TOPUP_DRAIN_PERCENT": "0"},
			wantVars: []string{"RULE_TOPUP_DRAIN_PERCENT"},
		},
		{
			name:     "retention shorter than the default drain window",
			env:      map[string]string{"ACTIVITY_RETENTION": "14m"},
			wantVars: []string{"ACTIVITY_RETENTION"},
		},
		{
			name:     "retention shorter than a configured velocity window",
			env:      map[string]string{"RULE_VELOCITY_WINDOW": "2h", "ACTIVITY_RETENTION": "90m"},
			wantVars: []string{"ACTIVITY_RETENTION"},
		},
		{
			name:     "retention not a duration",
			env:      map[string]string{"ACTIVITY_RETENTION": "one day"},
			wantVars: []string{"ACTIVITY_RETENTION"},
			leaked:   []string{"one day"},
		},
		{
			name:     "app user equals owner",
			env:      map[string]string{"POSTGRES_USER": "same_user", "POSTGRES_APP_USER": "same_user"},
			wantVars: []string{"POSTGRES_APP_USER"},
			leaked:   []string{"same_user", ownerPassword, appPassword},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Load(env(tt.env))
			if err == nil {
				t.Fatal("Load returned nil error")
			}
			msg := err.Error()
			for _, v := range tt.wantVars {
				if !strings.Contains(msg, v) {
					t.Errorf("error %q does not name %s", msg, v)
				}
			}
			for _, v := range tt.leaked {
				if strings.Contains(msg, v) {
					t.Errorf("error %q contains the value %q", msg, v)
				}
			}
		})
	}
}

func TestDSN(t *testing.T) {
	p := Postgres{
		Host: "db", Port: 5432, DB: "walletrisk",
		OwnerUser: "owner", OwnerPassword: NewSecret("p@ss/w:rd"),
		AppUser: "app", AppPassword: NewSecret(appPassword),
	}
	//nolint:gosec // G101: test fixture; checks that special characters in the password are escaped
	if got, want := p.OwnerDSN().Reveal(), "postgres://owner:p%40ss%2Fw%3Ard@db:5432/walletrisk"; got != want {
		t.Errorf("OwnerDSN = %q, want %q", got, want)
	}
	if got, want := p.AppDSN().Reveal(), "postgres://app:"+appPassword+"@db:5432/walletrisk"; got != want {
		t.Errorf("AppDSN = %q, want %q", got, want)
	}
}

// TestSecretsAreRedacted renders the config, its secrets and its DSNs through every output
// path a secret could leak through and checks that no password appears in any of them.
func TestSecretsAreRedacted(t *testing.T) {
	cfg, err := Load(env(nil))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	secret := cfg.Postgres.AppPassword
	dsn := cfg.Postgres.AppDSN()

	logged := func(h func(*bytes.Buffer) slog.Handler, v any) string {
		var buf bytes.Buffer
		slog.New(h(&buf)).Info("msg", "value", v)
		return buf.String()
	}
	jsonHandler := func(b *bytes.Buffer) slog.Handler { return slog.NewJSONHandler(b, nil) }
	textHandler := func(b *bytes.Buffer) slog.Handler { return slog.NewTextHandler(b, nil) }
	marshal := func(v any) string {
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatalf("json.Marshal: %v", err)
		}
		return string(b)
	}

	outputs := map[string]string{
		"secret String()": secret.String(),
		"dsn String()":    dsn.String(),
		"json secret":     marshal(secret),
		"json config":     marshal(cfg),
		"slog json dsn":   logged(jsonHandler, dsn),
		"slog json cfg":   logged(jsonHandler, cfg),
		"slog text dsn":   logged(textHandler, dsn),
		"slog text cfg":   logged(textHandler, cfg),
	}
	for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q", "%x", "%X", "%d"} {
		outputs["fmt "+verb+" secret"] = fmt.Sprintf(verb, secret)
		outputs["fmt "+verb+" dsn"] = fmt.Sprintf(verb, dsn)
		outputs["fmt "+verb+" config"] = fmt.Sprintf(verb, cfg)
		outputs["fmt "+verb+" pointer to config"] = fmt.Sprintf(verb, &cfg)
	}

	for name, out := range outputs {
		for _, pw := range []string{ownerPassword, appPassword} {
			for _, form := range []string{pw, fmt.Sprintf("%x", pw), fmt.Sprintf("%X", pw)} {
				if strings.Contains(out, form) {
					t.Errorf("%s leaks a password: %s", name, out)
				}
			}
		}
		if !strings.Contains(out, redacted) && !strings.Contains(out, fmt.Sprintf("%x", redacted)) &&
			!strings.Contains(out, fmt.Sprintf("%X", redacted)) {
			t.Errorf("%s does not show the redaction marker: %s", name, out)
		}
	}
}
