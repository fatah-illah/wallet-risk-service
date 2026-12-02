// Package testsupport starts the dependencies integration tests need. Only tests import it, so
// none of it reaches the service binary.
package testsupport

import (
	"context"
	"fmt"
	"net/netip"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"

	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"

	"github.com/fatah-illah/wallet-risk-service/internal/config"
)

// Owner credentials of the test container. The owner is the image's bootstrap superuser, as in
// compose.yaml.
const (
	OwnerUser     = "walletrisk"
	OwnerPassword = "test-owner-password"
)

// Postgres is a running test server.
type Postgres struct {
	Container *tcpostgres.PostgresContainer
	Host      string
	Port      int
}

// StartPostgres starts the compose.yaml postgres image on a random host port. The caller
// terminates the container.
func StartPostgres(ctx context.Context) (*Postgres, error) {
	return startPostgres(ctx)
}

// StartPostgresOnPort starts it on a fixed host port, so a test can stop and start the container
// and clients reconnect to the same address. (Docker gives a random port a new number on every
// start.)
func StartPostgresOnPort(ctx context.Context, hostPort int) (*Postgres, error) {
	return startPostgres(ctx, testcontainers.WithHostConfigModifier(func(hc *container.HostConfig) {
		hc.PortBindings = network.PortMap{
			network.MustParsePort("5432/tcp"): {{HostIP: netip.MustParseAddr("127.0.0.1"), HostPort: strconv.Itoa(hostPort)}},
		}
	}))
}

func startPostgres(ctx context.Context, opts ...testcontainers.ContainerCustomizer) (*Postgres, error) {
	image, err := ComposeImage("postgres")
	if err != nil {
		return nil, err
	}
	c, err := tcpostgres.Run(ctx, image, append([]testcontainers.ContainerCustomizer{
		tcpostgres.WithDatabase(OwnerUser),
		tcpostgres.WithUsername(OwnerUser),
		tcpostgres.WithPassword(OwnerPassword),
		tcpostgres.BasicWaitStrategies(),
	}, opts...)...)
	if err != nil {
		if c != nil {
			_ = testcontainers.TerminateContainer(c)
		}
		return nil, fmt.Errorf("start %s: %w", image, err)
	}
	host, err := c.Host(ctx)
	if err != nil {
		_ = testcontainers.TerminateContainer(c)
		return nil, fmt.Errorf("container host: %w", err)
	}
	port, err := c.MappedPort(ctx, "5432/tcp")
	if err != nil {
		_ = testcontainers.TerminateContainer(c)
		return nil, fmt.Errorf("container port: %w", err)
	}
	return &Postgres{Container: c, Host: host, Port: int(port.Num())}, nil
}

// NewDatabase creates an empty database of its own on the server and returns the settings for
// it: the container's owner, and an app role named after the database that no other test uses.
// Nothing is migrated yet.
func (p *Postgres) NewDatabase(t *testing.T) config.Postgres {
	t.Helper()
	n := dbSeq.Add(1)
	name := fmt.Sprintf("t%d", n)
	cfg := config.Postgres{
		Host:          p.Host,
		Port:          p.Port,
		DB:            OwnerUser,
		OwnerUser:     OwnerUser,
		OwnerPassword: config.NewSecret(OwnerPassword),
		AppUser:       name + "_app",
		AppPassword:   config.NewSecret(fmt.Sprintf("app-pw-%d", n)),
	}

	admin, err := pgx.Connect(t.Context(), cfg.OwnerDSN().Reveal())
	if err != nil {
		t.Fatalf("connect as owner: %v", err)
	}
	defer func() { _ = admin.Close(context.Background()) }()
	if _, err := admin.Exec(t.Context(), "CREATE DATABASE "+name); err != nil {
		t.Fatalf("create database: %v", err)
	}
	cfg.DB = name
	return cfg
}

var dbSeq atomic.Int64
