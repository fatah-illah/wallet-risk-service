#!/usr/bin/env bash
# End-to-end check of the whole flow against the running e2e stack (compose.e2e.yaml):
#
#   ledger API (top-ups, transfers) -> outbox -> Kafka -> wallet-risk-service -> alerts API
#
# Registers users and opens wallets through wallet-ledger-api, then moves money so that each rule
# fires: a large transfer (LARGE_TRANSFER), a top-up drained within the window (TOPUP_THEN_DRAIN)
# and a burst of fast transfers (VELOCITY, exactly one alert). Every money request carries an
# Idempotency-Key. It then polls the alerts API until the alerts appear, checks that none is
# duplicated, that replaying requests with the same Idempotency-Key creates no event or alert, and
# that /metrics counts the events.
#
# Every check is on this run's own wallets and on metric deltas, so it can run again on a stack
# that already has data. It assumes the default rule thresholds (docs/PLAN.md, "v1 rules").
# On the first unexpected result it prints the response and exits 1. It never prints a secret:
# tokens in responses are redacted, and passwords are never echoed.
#
# Needs only bash and curl. Settings (environment variables):
#   LEDGER_URL    default http://127.0.0.1:${LEDGER_PORT:-8080}
#   RISK_URL      default http://127.0.0.1:${APP_PORT:-8081}
#   E2E_TIMEOUT   seconds to wait for readiness, alerts and metrics; default 90
set -euo pipefail

cd "$(dirname "$0")/.."

env_value() { # read a non-secret KEY=value from .env without executing it
  [[ -f .env ]] && grep -E "^$1=" .env | tail -n 1 | cut -d= -f2- || true
}

LEDGER_PORT="${LEDGER_PORT:-$(env_value LEDGER_PORT)}"
APP_PORT="${APP_PORT:-$(env_value APP_PORT)}"
LEDGER_URL="${LEDGER_URL:-http://127.0.0.1:${LEDGER_PORT:-8080}}"
RISK_URL="${RISK_URL:-http://127.0.0.1:${APP_PORT:-8081}}"
E2E_TIMEOUT="${E2E_TIMEOUT:-90}"

WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT
CHECKS=0

# ---- helpers ------------------------------------------------------------------------------------

new_key() { # a fresh Idempotency-Key (UUID)
  if [[ -r /proc/sys/kernel/random/uuid ]]; then cat /proc/sys/kernel/random/uuid
  elif command -v uuidgen >/dev/null; then uuidgen | tr 'A-Z' 'a-z'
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
# second for up to E2E_TIMEOUT seconds.
wait_for() { # wait_for CHECK_FN "description"
  local deadline=$((SECONDS + E2E_TIMEOUT)) rc
  while :; do
    rc=0
    "$1" || rc=$?
    case $rc in
      0) ok "$2 (after $((SECONDS - deadline + E2E_TIMEOUT)) s)"; return ;;
      2) fail "$2: unexpected result" ;;
    esac
    ((SECONDS < deadline)) || fail "$2: not reached within ${E2E_TIMEOUT}s"
    sleep 1
  done
}

# ---- ledger operations (each money request with a new Idempotency-Key) --------------------------

register() { # register NAME -> sets TOKEN, WALLET, NUMBER
  local email="e2e.$RUN.$1@example.com"
  ledger POST /auth/register "{\"email\":\"$email\",\"password\":\"$USER_PASSWORD\",\"fullName\":\"E2E $1\"}"
  expect 201 "register $1"
  TOKEN=$(field accessToken)
  [[ -n $TOKEN ]] || fail "register $1: no accessToken"
  ledger POST /wallets "" "$TOKEN"
  expect 201 "$1 opens a wallet"
  WALLET=$(field id)
  NUMBER=$(field walletNumber)
  [[ -n $WALLET && -n $NUMBER ]] || fail "$1's wallet: no id or walletNumber"
}

top_up() { # top_up TOKEN WALLET AMOUNT DESCRIPTION [KEY] -> sets LAST_ID, LAST_KEY
  LAST_KEY=${5:-$(new_key)}
  ledger POST "/wallets/$2/top-ups" "{\"amount\":$3}" "$1" "$LAST_KEY"
  expect 201 "$4"
  LAST_ID=$(field id)
}

transfer() { # transfer TOKEN FROM_WALLET TO_NUMBER AMOUNT DESCRIPTION [KEY] -> sets LAST_ID, LAST_KEY
  LAST_KEY=${6:-$(new_key)}
  ledger POST /transfers "{\"fromWalletId\":\"$2\",\"toWalletNumber\":\"$3\",\"amount\":$4}" "$1" "$LAST_KEY"
  expect 201 "$5"
  LAST_ID=$(field id)
}

# ---- alerts API ---------------------------------------------------------------------------------

# load_alerts WALLET -> ALERTS_BODY; fails on anything but one complete page of results.
load_alerts() {
  http GET "$RISK_URL/api/v1/alerts?walletId=$1&limit=100"
  [[ $STATUS == 200 ]] || fail "GET alerts for wallet $1 (expected HTTP 200)"
  [[ $BODY == *'"nextCursor":null'* ]] || fail "alerts for wallet $1 span more than one page"
  ALERTS_BODY=$BODY
}

# The alert fields come in a fixed order: id, rule, walletId, eventId, amount, details, ...
alert_rules_and_events() { # one "RULE EVENT_ID" line per alert in ALERTS_BODY
  { grep -oE '"rule":"[A-Z_]+","walletId":"[^"]*","eventId":"[^"]*"' <<<"$ALERTS_BODY" || true; } \
    | sed -E 's/"rule":"([A-Z_]+)","walletId":"[^"]*","eventId":"([^"]*)"/\1 \2/'
}
alert_ids() { { grep -oE '\{"id":"[^"]*"' <<<"$ALERTS_BODY" || true; } | cut -d'"' -f4; }
count_rule() { { grep -oE "\"rule\":\"$1\"" <<<"$ALERTS_BODY" || true; } | wc -l | tr -d ' '; }
count_all() { { grep -oE '"rule":"[A-Z_]+"' <<<"$ALERTS_BODY" || true; } | wc -l | tr -d ' '; }

# alerts_match WALLET "RULE=N ..." -> 0 when the wallet has exactly these alerts, 1 while some are
# still missing, 2 when there are already more than expected.
alerts_match() {
  local wallet=$1 spec=$2 pair rule want have total=0 done=0
  load_alerts "$wallet"
  for pair in $spec; do
    rule=${pair%=*} want=${pair#*=}
    have=$(count_rule "$rule")
    total=$((total + want))
    ((have > want)) && return 2
    ((have < want)) && done=1
  done
  (($(count_all) > total)) && return 2 # a rule that should not have fired
  return $done
}

# ---- metrics ------------------------------------------------------------------------------------

load_metrics() {
  http GET "$RISK_URL/metrics"
  [[ $STATUS == 200 ]] || fail "GET /metrics (expected HTTP 200)"
  METRICS=$BODY
}
# metric 'name{labels}' -> its value from METRICS as an integer, 0 when the series is absent
metric() {
  local line
  line=$(grep -F "$1 " <<<"$METRICS" | head -n 1 || true)
  [[ -n $line ]] || { echo 0; return; }
  printf '%.0f\n' "${line##* }"
}

M_TOPUP='wallet_risk_events_processed_total{event_type="TopUpCompleted",result="recorded"}'
M_TRANSFER='wallet_risk_events_processed_total{event_type="TransferCompleted",result="recorded"}'
M_LARGE='wallet_risk_alerts_raised_total{rule="LARGE_TRANSFER"}'
M_DRAIN='wallet_risk_alerts_raised_total{rule="TOPUP_THEN_DRAIN"}'
M_VELOCITY='wallet_risk_alerts_raised_total{rule="VELOCITY"}'

# =================================================================================================

printf 'End-to-end run: ledger %s, risk service %s\n' "$LEDGER_URL" "$RISK_URL"

step "0. Both services are ready"
ledger_ready() { curl -sf --max-time 5 "$LEDGER_URL/actuator/health/readiness" >/dev/null || return 1; }
risk_ready() { curl -sf --max-time 5 "$RISK_URL/readyz" >/dev/null || return 1; }
wait_for ledger_ready "wallet-ledger-api is ready"
wait_for risk_ready "wallet-risk-service is ready"

load_metrics
BASE_TOPUP=$(metric "$M_TOPUP")
BASE_TRANSFER=$(metric "$M_TRANSFER")
BASE_LARGE=$(metric "$M_LARGE")
BASE_DRAIN=$(metric "$M_DRAIN")
BASE_VELOCITY=$(metric "$M_VELOCITY")

RUN="$(date +%s)$RANDOM"
USER_PASSWORD="e2e-$(new_key)" # never printed

step "1. Register four users, one wallet each"
register large;    L_TOKEN=$TOKEN L_WALLET=$WALLET
register drain;    D_TOKEN=$TOKEN D_WALLET=$WALLET
register velocity; V_TOKEN=$TOKEN V_WALLET=$WALLET
register payee;    P_WALLET=$WALLET P_NUMBER=$NUMBER
printf '      wallets: large %s, drain %s, velocity %s, payee %s\n' \
  "$L_WALLET" "$D_WALLET" "$V_WALLET" "$P_WALLET"

# Expected events from here on: 3 top-ups and 10 transfers (1 + 2 + 7), plus the marker of step 6.
step "2. LARGE_TRANSFER: top up 30,000,000, transfer 12,000,000 (40%: no drain alert)"
top_up "$L_TOKEN" "$L_WALLET" 30000000 "top-up 30,000,000"
L_TOPUP_ID=$LAST_ID L_TOPUP_KEY=$LAST_KEY
transfer "$L_TOKEN" "$L_WALLET" "$P_NUMBER" 12000000 "transfer 12,000,000"
L_TRANSFER_ID=$LAST_ID L_TRANSFER_KEY=$LAST_KEY

step "3. TOPUP_THEN_DRAIN: top up 5,000,000, transfer 3,000,000 (60%) then 1,500,000 (90%)"
top_up "$D_TOKEN" "$D_WALLET" 5000000 "top-up 5,000,000"
transfer "$D_TOKEN" "$D_WALLET" "$P_NUMBER" 3000000 "transfer 3,000,000"
transfer "$D_TOKEN" "$D_WALLET" "$P_NUMBER" 1500000 "transfer 1,500,000"

step "4. VELOCITY: top up 1,000,000, then 7 transfers of 10,000 in a row (5 within 10 min fire)"
top_up "$V_TOKEN" "$V_WALLET" 1000000 "top-up 1,000,000"
for i in 1 2 3 4 5 6 7; do
  transfer "$V_TOKEN" "$V_WALLET" "$P_NUMBER" 10000 "fast transfer $i of 7"
done

step "5. The alerts API shows exactly the expected alerts"
large_alerts() { alerts_match "$L_WALLET" "LARGE_TRANSFER=1"; }
drain_alerts() { alerts_match "$D_WALLET" "TOPUP_THEN_DRAIN=1"; }
velocity_alerts() { alerts_match "$V_WALLET" "VELOCITY=1"; }
wait_for large_alerts "large wallet: 1 LARGE_TRANSFER"
grep -qF "\"transferId\":\"$L_TRANSFER_ID\"" <<<"$ALERTS_BODY" \
  || { BODY=$ALERTS_BODY; fail "the LARGE_TRANSFER alert does not name transfer $L_TRANSFER_ID"; }
ok "the LARGE_TRANSFER alert names the 12,000,000 transfer"
wait_for drain_alerts "drain wallet: 1 TOPUP_THEN_DRAIN"
wait_for velocity_alerts "velocity wallet: 1 VELOCITY"

# Every event processed: all 13 must be recorded, not only the ones that raised alerts.
events_recorded() {
  load_metrics
  local topups=$(($(metric "$M_TOPUP") - BASE_TOPUP)) transfers=$(($(metric "$M_TRANSFER") - BASE_TRANSFER))
  BODY="TopUpCompleted recorded +$topups, TransferCompleted recorded +$transfers"
  ((topups > 3 || transfers > 10)) && return 2
  ((topups == 3 && transfers == 10))
}
wait_for events_recorded "/metrics: +3 TopUpCompleted, +10 TransferCompleted recorded"

step "6. Replays with the same Idempotency-Key create no new event or alert"
top_up "$L_TOKEN" "$L_WALLET" 30000000 "top-up replayed with its key" "$L_TOPUP_KEY"
expect_equal "$(field id)" "$L_TOPUP_ID" "the replay returns the same top-up id"
grep -qi '^Idempotent-Replayed: true' <<<"$HEADERS" || fail "top-up replay: no Idempotent-Replayed header"
ok "the top-up replay has Idempotent-Replayed: true"
transfer "$L_TOKEN" "$L_WALLET" "$P_NUMBER" 12000000 "transfer replayed with its key" "$L_TRANSFER_KEY"
expect_equal "$(field id)" "$L_TRANSFER_ID" "the replay returns the same transfer id"
grep -qi '^Idempotent-Replayed: true' <<<"$HEADERS" || fail "transfer replay: no Idempotent-Replayed header"
ok "the transfer replay has Idempotent-Replayed: true"

# A marker after the replays: a new 10,000,000 transfer from the same wallet (22,000,000 drained =
# 73%: no drain alert). Events of one wallet share its Kafka key, so once the marker's alert is
# there, any event the replays had produced would have been processed before it.
transfer "$L_TOKEN" "$L_WALLET" "$P_NUMBER" 10000000 "marker transfer 10,000,000 (new key)"
MARKER_ID=$LAST_ID
marker_alert() {
  alerts_match "$L_WALLET" "LARGE_TRANSFER=2" || return $?
  grep -qF "\"transferId\":\"$MARKER_ID\"" <<<"$ALERTS_BODY" || return 2
}
wait_for marker_alert "large wallet: the marker raised its alert, 2 LARGE_TRANSFER in all"
grep -qF "\"transferId\":\"$L_TRANSFER_ID\"" <<<"$ALERTS_BODY" \
  || { BODY=$ALERTS_BODY; fail "the first LARGE_TRANSFER alert is gone"; }
ok "the replayed transfer still has exactly one alert"

load_metrics
expect_equal "$(($(metric "$M_TOPUP") - BASE_TOPUP))" 3 \
  "/metrics: still +3 TopUpCompleted recorded (the replayed top-up made no event)"
expect_equal "$(($(metric "$M_TRANSFER") - BASE_TRANSFER))" 11 \
  "/metrics: +11 TransferCompleted recorded (10 + the marker; the replay made no event)"

step "7. No alert is duplicated, and /metrics counts the alerts"
ALL_IDS="" ALL_PAIRS=""
for spec in "$L_WALLET:LARGE_TRANSFER=2" "$D_WALLET:TOPUP_THEN_DRAIN=1" \
  "$V_WALLET:VELOCITY=1" "$P_WALLET:"; do
  wallet=${spec%%:*} rules=${spec#*:}
  rc=0
  alerts_match "$wallet" "$rules" || rc=$?
  ((rc == 0)) || { BODY=$ALERTS_BODY; fail "wallet $wallet: expected exactly '${rules:-no alerts}'"; }
  ALL_IDS+="$(alert_ids)"$'\n'
  ALL_PAIRS+="$(alert_rules_and_events)"$'\n'
done
ok "final alert sets: large 2 LARGE_TRANSFER, drain 1 TOPUP_THEN_DRAIN, velocity 1 VELOCITY, payee none"
DUP_IDS=$(grep -v '^$' <<<"$ALL_IDS" | sort | uniq -d)
DUP_PAIRS=$(grep -v '^$' <<<"$ALL_PAIRS" | sort | uniq -d)
[[ -z $DUP_IDS ]] || { BODY=$DUP_IDS; fail "an alert id appears twice"; }
[[ -z $DUP_PAIRS ]] || { BODY=$DUP_PAIRS; fail "a (rule, eventId) pair has two alerts"; }
expect_equal "$(grep -c . <<<"$ALL_IDS")" 4 "4 alerts in all, each with its own id and (rule, eventId)"

load_metrics
expect_equal "$(($(metric "$M_LARGE") - BASE_LARGE))" 2 "/metrics: alerts_raised_total LARGE_TRANSFER +2"
expect_equal "$(($(metric "$M_DRAIN") - BASE_DRAIN))" 1 "/metrics: alerts_raised_total TOPUP_THEN_DRAIN +1"
expect_equal "$(($(metric "$M_VELOCITY") - BASE_VELOCITY))" 1 "/metrics: alerts_raised_total VELOCITY +1"

printf '\nAll %d checks passed.\n' "$CHECKS"
