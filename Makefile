# Tool versions, verified on proxy.golang.org (see docs/PLAN.md, "Pinned versions").
# CI uses the same golangci-lint version.
GOLANGCI_LINT_VERSION := v2.15.0
GOVULNCHECK_VERSION   := v1.10.0

BINARY := bin/wallet-risk-service

# Extra flags for go test. CI passes -count=1 so container tests never come from the test cache.
GOTESTFLAGS ?=

.PHONY: fmt vet lint test vuln build

fmt:
	gofmt -l -w .

vet:
	go vet ./...

lint:
	go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION) run ./...

test:
	go test -race $(GOTESTFLAGS) ./...

vuln:
	go run golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION) ./...

build:
	CGO_ENABLED=0 go build -trimpath -o $(BINARY) ./cmd/wallet-risk-service
