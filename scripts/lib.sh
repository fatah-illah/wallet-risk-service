# shellcheck shell=bash
# Shared helpers of scripts/e2e.sh and scripts/crash.sh: HTTP calls with curl, checks that stop
# at the first surprise, and polling. Source it after `set -euo pipefail`; it creates a work
# directory (removed on exit) and reads WAIT_TIMEOUT (seconds) in wait_for.
# Never prints a secret: tokens in printed bodies are redacted.

env_value() { # read a non-secret KEY=value from .env without executing it
  [[ -f .env ]] && grep -E "^$1=" .env | tail -n 1 | cut -d= -f2- || true
}

WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT
CHECKS=0
WAIT_TIMEOUT="${WAIT_TIMEOUT:-90}"

new_key() { # a fresh Idempotency-Key (UUID)
  if [[ -r /proc/sys/kernel/random/uuid ]]; then cat /proc/sys/kernel/random/uuid
  elif command -v uuidgen >/dev/null; then uuidgen | tr '[:upper:]' '[:lower:]'
  else printf 'e2e-%s-%s-%s-%s' "$(date +%s)" "$RANDOM" "$RANDOM" "$RANDOM"
  fi
}

redact() { # hide every "...token":"value" (access tokens) from printed bodies
  sed -E 's/"([A-Za-z]*[Tt]oken)":"[^"]*"/"\1":"<redacted>"/g'
}

# http METHOD URL [BODY] [TOKEN] [IDEMPOTENCY_KEY] -> sets STATUS, BODY, HEADERS
http() {
  local method=$1 url=$2 body=${3:-} token=${4:-} key=${5:-}
  local args=(-s -X "$method" -D "$WORK/headers" -o "$WORK/body" -w '%{http_code}' --max-time 15)
  [[ -n $token ]] && args+=(-H "Authorization: Bearer $token")
  [[ -n $key ]] && args+=(-H "Idempotency-Key: $key")
  [[ -n $body ]] && args+=(-H 'Content-Type: application/json' --data "$body")
  : >"$WORK/body"
  : >"$WORK/headers"
  STATUS=$(curl "${args[@]}" "$url") || STATUS=000 # 000: no HTTP response (connection failed)
  BODY=$(cat "$WORK/body")
  HEADERS=$(tr -d '\r' <"$WORK/headers")
}
ledger() { local m=$1 p=$2; shift 2; http "$m" "$LEDGER_URL/api/v1$p" "$@"; }

# field NAME: the first "NAME":"text" or "NAME":number in BODY (compact JSON)
field() {
  { printf '%s' "$BODY" | grep -oE "\"$1\":(\"[^\"]*\"|-?[0-9]+)" || true; } \
    | head -n 1 | sed -E "s/^\"$1\":\"?([^\"]*)\"?$/\1/"
}

fail() {
  printf '\n  FAILED: %s\n  HTTP %s\n  %s\n' "$1" "${STATUS:-}" "$(printf '%s' "${BODY:-}" | redact)" >&2
  exit 1
}

ok() {
  CHECKS=$((CHECKS + 1))
  printf '  ok  %s\n' "$1"
}

expect() { # expect STATUS "description"
  [[ $STATUS == "$1" ]] || fail "$2 (expected HTTP $1)"
  ok "$(printf '%-66s HTTP %s' "$2" "$STATUS")"
}

expect_equal() { # expect_equal ACTUAL EXPECTED "description"
  [[ $1 == "$2" ]] || fail "$3: expected '$2', got '$1'"
  ok "$3"
}

step() { printf '\n%s\n' "$1"; }

# Polls CHECK_FN (no arguments; returns 0 when done, 1 to keep waiting, 2 to fail now) once a
# second for up to WAIT_TIMEOUT seconds.
wait_for() { # wait_for CHECK_FN "description"
  local deadline=$((SECONDS + WAIT_TIMEOUT)) rc
  while :; do
    rc=0
    "$1" || rc=$?
    case $rc in
      0) ok "$2 (after $((SECONDS - deadline + WAIT_TIMEOUT)) s)"; return ;;
      2) fail "$2: unexpected result" ;;
    esac
    ((SECONDS < deadline)) || fail "$2: not reached within ${WAIT_TIMEOUT}s"
    sleep 1
  done
}
