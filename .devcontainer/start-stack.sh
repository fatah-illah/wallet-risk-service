#!/usr/bin/env bash
# Dev container / Codespaces: start the end-to-end stack (compose.yaml + compose.e2e.yaml:
# wallet-ledger-api, both databases, Kafka and this service) on every container start.
# The docker-in-docker feature starts dockerd in the background, so wait for it first.
set -euo pipefail
cd "$(dirname "$0")/.."

# devcontainer.json sets it for every terminal too, so plain `docker compose ...` uses both files.
export COMPOSE_FILE="${COMPOSE_FILE:-compose.yaml:compose.e2e.yaml}"

for _ in $(seq 1 60); do
  docker info >/dev/null 2>&1 && break
  sleep 1
done
docker info >/dev/null 2>&1 || { echo "start-stack: the Docker daemon did not start" >&2; exit 1; }

# The first start builds both services (the ledger from its pinned Git commit) and takes a few
# minutes; later starts reuse the images.
docker compose up --build -d --wait --wait-timeout 900
echo "Stack ready: ledger API on port 8080 (opens Swagger UI), risk alerts API on port 8081."
echo "Run the end-to-end check with: bash scripts/e2e.sh"
