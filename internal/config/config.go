// Package config reads the service configuration from environment variables once, at startup.
package config

import (
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"regexp"
	"strconv"
	"strings"
)

// Config is the whole service configuration.
type Config struct {
	// HTTPPort is the port of the HTTP server (health, metrics, alerts API).
	HTTPPort int
	LogLevel slog.Level
	Postgres Postgres
	// KafkaBrokers are the seed brokers, as host:port.
	KafkaBrokers []string
}

// Postgres holds the connection settings for the service's own database. The owner role runs
// migrations; the app role is the least-privilege role the service connects as.
type Postgres struct {
	Host          string
	Port          int
	DB            string
	OwnerUser     string
	OwnerPassword Secret
	AppUser       string
	AppPassword   Secret
}

// HTTPAddr is the listen address of the HTTP server.
func (c Config) HTTPAddr() string {
	return net.JoinHostPort("", strconv.Itoa(c.HTTPPort))
}

// OwnerDSN is the connection URL for the owner role. It contains the password.
func (p Postgres) OwnerDSN() Secret {
	return p.dsn(p.OwnerUser, p.OwnerPassword)
}

// AppDSN is the connection URL for the app role. It contains the password.
func (p Postgres) AppDSN() Secret {
	return p.dsn(p.AppUser, p.AppPassword)
}

func (p Postgres) dsn(user string, password Secret) Secret {
	u := url.URL{
		Scheme: "postgres",
		User:   url.UserPassword(user, password.Reveal()),
		Host:   net.JoinHostPort(p.Host, strconv.Itoa(p.Port)),
		Path:   "/" + p.DB,
	}
	return NewSecret(u.String())
}

// LookupFunc has the signature of os.LookupEnv. Tests pass a map lookup instead.
type LookupFunc func(key string) (string, bool)

// Load reads and validates the configuration. A blank variable counts as unset. On failure the
// error lists every invalid variable by name; it never contains a variable's value.
func Load(lookup LookupFunc) (Config, error) {
	l := loader{lookup: lookup}

	cfg := Config{
		HTTPPort: l.port("HTTP_PORT", 8081),
		LogLevel: l.logLevel("LOG_LEVEL", slog.LevelInfo),
		Postgres: Postgres{
			Host:          l.str("POSTGRES_HOST", "localhost"),
			Port:          l.port("POSTGRES_PORT", 5432),
			DB:            l.str("POSTGRES_DB", "walletrisk"),
			OwnerUser:     l.roleName("POSTGRES_USER", "walletrisk"),
			OwnerPassword: l.secret("POSTGRES_PASSWORD"),
			AppUser:       l.roleName("POSTGRES_APP_USER", "walletrisk_app"),
			AppPassword:   l.secret("POSTGRES_APP_PASSWORD"),
		},
		KafkaBrokers: l.hostPorts("KAFKA_BROKERS", "localhost:9092"),
	}
	if cfg.Postgres.AppUser == cfg.Postgres.OwnerUser {
		l.fail("POSTGRES_APP_USER", "must differ from POSTGRES_USER (the app must not connect as the owner)")
	}
	if p := cfg.Postgres; p.AppPassword.Reveal() != "" && p.AppPassword.Reveal() == p.OwnerPassword.Reveal() {
		l.fail("POSTGRES_APP_PASSWORD", "must differ from POSTGRES_PASSWORD")
	}

	if len(l.problems) > 0 {
		return Config{}, fmt.Errorf("invalid configuration: %s", strings.Join(l.problems, "; "))
	}
	return cfg, nil
}

type loader struct {
	lookup   LookupFunc
	problems []string
}

// fail records a problem. The message must describe the rule, never the value.
func (l *loader) fail(key, problem string) {
	l.problems = append(l.problems, key+" "+problem)
}

func (l *loader) get(key string) (string, bool) {
	v, ok := l.lookup(key)
	if !ok || strings.TrimSpace(v) == "" {
		return "", false
	}
	return v, true
}

func (l *loader) str(key, def string) string {
	if v, ok := l.get(key); ok {
		return v
	}
	return def
}

// roleNamePattern is the shape accepted for PostgreSQL role names: lower case, so the name needs
// no quoting rules to be understood, and at most 63 bytes, PostgreSQL's identifier limit.
var roleNamePattern = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,62}$`)

func (l *loader) roleName(key, def string) string {
	v := l.str(key, def)
	if !roleNamePattern.MatchString(v) {
		l.fail(key, "must match "+roleNamePattern.String())
	}
	return v
}

func (l *loader) secret(key string) Secret {
	v, ok := l.get(key)
	if !ok {
		l.fail(key, "is required")
	}
	return NewSecret(v)
}

func (l *loader) port(key string, def int) int {
	v, ok := l.get(key)
	if !ok {
		return def
	}
	// The strconv error is not wrapped: its text contains the value.
	n, err := strconv.Atoi(v)
	if err != nil || n < 1 || n > 65535 {
		l.fail(key, "must be an integer from 1 to 65535")
		return 0
	}
	return n
}

// hostPorts reads a comma-separated list of host:port addresses.
func (l *loader) hostPorts(key, def string) []string {
	var addrs []string
	for _, a := range strings.Split(l.str(key, def), ",") {
		a = strings.TrimSpace(a)
		host, port, err := net.SplitHostPort(a)
		n, perr := strconv.Atoi(port)
		if err != nil || host == "" || perr != nil || n < 1 || n > 65535 {
			l.fail(key, "must be a comma-separated list of host:port")
			return nil
		}
		addrs = append(addrs, a)
	}
	return addrs
}

func (l *loader) logLevel(key string, def slog.Level) slog.Level {
	v, ok := l.get(key)
	if !ok {
		return def
	}
	switch strings.ToLower(v) {
	case "debug":
		return slog.LevelDebug
	case "info":
		return slog.LevelInfo
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	}
	l.fail(key, "must be one of debug, info, warn, error")
	return def
}
