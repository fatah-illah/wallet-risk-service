package testsupport

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
)

// ComposeImage returns the image of the given repository (e.g. "postgres", "apache/kafka") as
// compose.yaml pins it. compose.yaml is the single place each tag is written, so tests always run
// the same servers as `docker compose up`.
func ComposeImage(repository string) (string, error) {
	return ComposeImageFrom(filepath.Join(repoRoot(), "compose.yaml"), repository)
}

// ComposeImageFrom reads the image of repository from the given compose file. It accepts an
// `image:` line with a YAML anchor (`image: &name repo:tag`), the way one tag is shared by
// two services.
func ComposeImageFrom(composeFile, repository string) (string, error) {
	data, err := os.ReadFile(composeFile) //nolint:gosec // G304: path built by the tests, not by input
	if err != nil {
		return "", fmt.Errorf("read compose file: %w", err)
	}
	line := regexp.MustCompile(`(?m)^\s*image:\s*(?:&\S+\s+)?(` + regexp.QuoteMeta(repository) + `:\S+)\s*$`)
	m := line.FindSubmatch(data)
	if m == nil {
		return "", fmt.Errorf("no 'image: %s:<tag>' line in %s", repository, composeFile)
	}
	return string(m[1]), nil
}

// repoRoot is the module root, found from this file's location so tests in any package agree.
func repoRoot() string {
	_, file, _, _ := runtime.Caller(0)
	return filepath.Join(filepath.Dir(file), "..", "..")
}
