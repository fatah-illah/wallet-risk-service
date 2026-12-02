// Package testsupport starts the dependencies integration tests need. Only tests import it, so
// none of it reaches the service binary.
package testsupport

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"runtime"

	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
)

// Owner credentials of the test container. The owner is the image's bootstrap superuser, as in
// compose.yaml.
const (
	OwnerUser     = "walletrisk"
	OwnerPassword = "test-owner-password"
)

var composeImage = regexp.MustCompile(`(?m)^\s*image:\s*(postgres:\S+)\s*$`)

// PostgresImage returns the postgres image of compose.yaml, the single place the tag is written,
// so tests always run the same server as `docker compose up`.
func PostgresImage() (string, error) {
	return PostgresImageFrom(filepath.Join(repoRoot(), "compose.yaml"))
}

// PostgresImageFrom reads the postgres image from the given compose file.
func PostgresImageFrom(composeFile string) (string, error) {
	data, err := os.ReadFile(composeFile) //nolint:gosec // G304: path built by the tests, not by input
	if err != nil {
		return "", fmt.Errorf("read compose file: %w", err)
	}
	m := composeImage.FindSubmatch(data)
	if m == nil {
		return "", fmt.Errorf("no 'image: postgres:<tag>' line in %s", composeFile)
	}
	return string(m[1]), nil
}

// repoRoot is the module root, found from this file's location so tests in any package agree.
func repoRoot() string {
	_, file, _, _ := runtime.Caller(0)
	return filepath.Join(filepath.Dir(file), "..", "..")
}

// Postgres is a running test server.
type Postgres struct {
	Container *tcpostgres.PostgresContainer
	Host      string
	Port      int
}

// StartPostgres starts the compose.yaml postgres image. The caller terminates the container.
func StartPostgres(ctx context.Context) (*Postgres, error) {
	image, err := PostgresImage()
	if err != nil {
		return nil, err
	}
	c, err := tcpostgres.Run(ctx, image,
		tcpostgres.WithDatabase(OwnerUser),
		tcpostgres.WithUsername(OwnerUser),
		tcpostgres.WithPassword(OwnerPassword),
		tcpostgres.BasicWaitStrategies(),
	)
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
