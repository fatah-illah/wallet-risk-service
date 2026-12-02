#!/usr/bin/env bash
# Crash/restart check of wallet-risk-service on the running e2e stack (compose.e2e.yaml), Step B10.
#
#   1. Clean run: about 500 top-ups and transfers through the ledger API among new wallets, each
#      with its own Idempotency-Key, with no kills. Waits until the backlog is drained and keeps
#      the alerts this traffic raised, with every id replaced by its request number.
#   2. Crash run: the same traffic again (the same plan, among another set of new wallets), paced
#      (CRASH_PACE_MS between requests), while the risk service is killed with `docker kill -s KILL`
#      at random moments (3 times) and restarted each time. The first kill comes at a random
#      request; each later one a random 0-5 requests after the restarted service has recorded its
#      first event, so it lands while the service works through the backlog that built up while it
#      was down. (A killed member stays in the consumer group until its session times out, about
#      45 s, so a restarted service waits that long before it consumes again; the pacing makes the
#      run long enough for three such restarts.) Each restart comes 5-25 requests after its kill. Waits until the backlog is drained (every outbox row published, the
#      group's lag 0 on the broker and in the service's own metric), then checks:
#        - the set of eventIds in processed_events equals the set in the ledger's outbox (so the
#          counts match: nothing lost, nothing extra)
#        - no (rule, eventId) has two alerts
#        - the crash run's alerts equal the clean run's (see below)
#        - nothing was written to the DLQ during the script
#   3. Republish: copies already-processed records from wallet.transfers back onto it and checks
#      that processed_events, alerts and the "recorded" metric do not change.
#
# Why the alerts of the two runs can be compared exactly: the rules see only event time and each
# wallet's own events, which share its Kafka key and so are processed in the order the ledger
# published them, whatever the restarts. Requests are sent one at a time, so each wallet's events
# come in the same order in both runs. The ids differ (new wallets, transfers and events), so each
# id is replaced by the request number or wallet number it belongs to before comparing. Times
# differ too, but no alert field compared holds a time, and each run must take less than the
# shortest rule window (10 min, checked), so every window boundary falls the same way.
#
# Database access is read-only: psql runs inside the database containers over their local socket
# (no password used or printed), with default_transaction_read_only=on. Prints counts and ids,
# never secrets: tokens in printed responses are redacted.
#
# Needs bash, curl and docker compose, and a running e2e stack. Uses COMPOSE_FILE (default
# compose.yaml:compose.e2e.yaml) and .env as docker compose does. Settings:
#   CRASH_REQUESTS   money requests per run, default 500
#   CRASH_WALLETS    new wallets per run, default 10
#   CRASH_KILLS      kills in the crash run, default 3
#   CRASH_PACE_MS    pause between requests of the crash run, default 400
#   CRASH_SEED       seed of the traffic plan (printed), default random
#   CRASH_REPUBLISH  records copied back per partition, default 20
#   CRASH_TIMEOUT    seconds to wait for readiness or a drained backlog, default 240
#   LEDGER_URL, RISK_URL as in scripts/e2e.sh
set -euo pipefail

cd "$(dirname "$0")/.."

# shellcheck source=scripts/lib.sh
source scripts/lib.sh

export COMPOSE_FILE="${COMPOSE_FILE:-compose.yaml:compose.e2e.yaml}"
LEDGER_PORT="${LEDGER_PORT:-$(env_value LEDGER_PORT)}"
APP_PORT="${APP_PORT:-$(env_value APP_PORT)}"
LEDGER_URL="${LEDGER_URL:-http://127.0.0.1:${LEDGER_PORT:-8080}}"
RISK_URL="${RISK_URL:-http://127.0.0.1:${APP_PORT:-8081}}"
REQUESTS="${CRASH_REQUESTS:-500}"
WALLETS="${CRASH_WALLETS:-10}"
KILLS="${CRASH_KILLS:-3}"
PACE_MS="${CRASH_PACE_MS:-400}"
SEED="${CRASH_SEED:-$((RANDOM * 32768 + RANDOM))}"
REPUBLISH="${CRASH_REPUBLISH:-20}"
WAIT_TIMEOUT="${CRASH_TIMEOUT:-240}"
RISK_DB="${POSTGRES_DB:-$(env_value POSTGRES_DB)}"
RISK_DB="${RISK_DB:-walletrisk}"
RISK_DB_USER="${POSTGRES_USER:-$(env_value POSTGRES_USER)}"
RISK_DB_USER="${RISK_DB_USER:-walletrisk}"

SERVICE=wallet-risk-service
GROUP=wallet-risk-service
TOPIC=wallet.transfers
DLQ_TOPIC=wallet.transfers.dlq
MAX_RUN_SECONDS=540 # under the shortest rule window (VELOCITY, 10 min)

# ---- read-only SQL, Kafka tools, metrics --------------------------------------------------------

sql() { # sql COMPOSE_SERVICE USER DB QUERY -> rows, fields separated by '|'
  docker compose exec -T -e PGOPTIONS='-c default_transaction_read_only=on' "$1" \
    psql -X -q -A -t -v ON_ERROR_STOP=1 -U "$2" -d "$3" -c "$4"
}
risk_sql() { sql postgres "$RISK_DB_USER" "$RISK_DB" "$1"; }
ledger_sql() { sql ledger-postgres walletledger walletledger "$1"; }

kafka() { docker compose exec -T kafka "/opt/kafka/bin/$1" --bootstrap-server kafka:9092 "${@:2}"; }

# partition_lags -> LAGS: one line per partition of the topic, "PARTITION END COMMITTED LAG".
# COMMITTED is the group's committed offset, or "-" if it has none (a fresh group, or a partition
# missing from the describe output). LAG is END - COMMITTED, or, with no committed offset,
# END - EARLIEST: a new group starts at the earliest record still in the log, so an empty
# partition (end offset 0) or one with nothing left to read counts as 0, and real records still
# count. Empty if the offsets can't be read.
partition_lags() {
  kafka kafka-get-offsets.sh --topic "$TOPIC" --time latest >"$WORK/end" 2>/dev/null || : >"$WORK/end"
  kafka kafka-get-offsets.sh --topic "$TOPIC" --time earliest >"$WORK/earliest" 2>/dev/null || : >"$WORK/earliest"
  { kafka kafka-consumer-groups.sh --describe --group "$GROUP" 2>/dev/null || true; } >"$WORK/group"
  LAGS=$(awk -v t="$TOPIC" '
    FILENAME == ARGV[1] { n = split($0, a, ":"); if (n == 3) end[a[2]] = a[3]; next }
    FILENAME == ARGV[2] { n = split($0, a, ":"); if (n == 3) first[a[2]] = a[3]; next }
    $2 == t && $4 ~ /^[0-9]+$/ { committed[$3] = $4 }
    END {
      for (p in end) {
        c = (p in committed) ? committed[p] : "-"
        from = (c == "-") ? ((p in first) ? first[p] : 0) : c
        printf "%d %d %s %d\n", p, end[p], c, end[p] - from
      }
    }' "$WORK/end" "$WORK/earliest" "$WORK/group" | sort -n)
}

# broker_lag -> the group's total lag on the topic from LAGS (call partition_lags first), or "?"
# when the offsets could not be read
broker_lag() {
  [[ -n $LAGS ]] || { echo "?"; return; }
  awk '{ s += $4 } END { print s + 0 }' <<<"$LAGS"
}

# lag_details -> "p0 end 12 committed 12 lag 0; p1 ..." from LAGS
lag_details() {
  [[ -n $LAGS ]] || { echo "partition offsets not available"; return; }
  awk '{ printf "%sp%s end %s committed %s lag %s", (NR > 1 ? "; " : ""), $1, $2, $3, $4 } END { print "" }' <<<"$LAGS"
}

dlq_records() { # records ever written to the DLQ (sum of its partitions' end offsets)
  kafka kafka-get-offsets.sh --topic "$DLQ_TOPIC" 2>/dev/null | awk -F: '{ s += $3 } END { print s + 0 }'
}

# load_metrics -> METRICS; returns 1 if the service does not answer
load_metrics() {
  http GET "$RISK_URL/metrics"
  [[ $STATUS == 200 ]] || return 1
  METRICS=$BODY
}
# metric_sum NAME [LABEL_TEXT] -> the sum of NAME's series containing LABEL_TEXT; empty if none
metric_sum() {
  awk -v n="$1{" -v f="${2:-}" 'index($0, n) == 1 && index($0, f) { s += $NF; c++ }
    END { if (c) printf "%.0f\n", s }' <<<"$METRICS"
}
recorded_metric() { metric_sum wallet_risk_events_processed_total 'result="recorded"'; }
duplicate_metric() { local v; v=$(metric_sum wallet_risk_events_processed_total 'result="duplicate"'); echo "${v:-0}"; }

risk_ready() { curl -sf --max-time 5 "$RISK_URL/readyz" >/dev/null || return 1; }
ledger_ready() { curl -sf --max-time 5 "$LEDGER_URL/actuator/health/readiness" >/dev/null || return 1; }

# drained: every outbox row published, the group's lag 0 on the broker and in the service's
# consumer_lag_records metric (refreshed every 15 s)
drained() {
  local unpublished lag mlag=""
  unpublished=$(ledger_sql "SELECT count(*) FROM outbox_events WHERE published_at IS NULL")
  partition_lags
  lag=$(broker_lag)
  if load_metrics; then mlag=$(metric_sum wallet_risk_consumer_lag_records); fi
  STATUS="-" BODY="unpublished outbox rows: $unpublished, broker lag: $lag, consumer_lag_records: ${mlag:-not reported yet}
  per partition: $(lag_details)"
  [[ $unpublished == 0 && $lag == 0 && $mlag == 0 ]]
}

# ---- the traffic plan ---------------------------------------------------------------------------

# make_plan -> PLAN: one line per money request, "U <wallet> <amount>" (top-up) or
# "T <from> <to> <amount>" (transfer). Deterministic for a seed. Each wallet starts with a top-up;
# about 15% of the rest are top-ups and 5% large transfers (10,000,000 to 15,000,000). A transfer
# the balance can't cover becomes a top-up of that amount, so every request succeeds.
make_plan() {
  local -a bal=()
  local i r from to amount
  PLAN=()
  RANDOM=$SEED
  for ((i = 0; i < WALLETS; i++)); do
    amount=$(((RANDOM % 26 + 5) * 1000000))
    bal[i]=$amount
    PLAN+=("U $i $amount")
  done
  while ((${#PLAN[@]} < REQUESTS)); do
    r=$((RANDOM % 100)) from=$((RANDOM % WALLETS))
    if ((r < 15)); then
      amount=$(((RANDOM % 200 + 1) * 100000))
      bal[from]=$((bal[from] + amount))
      PLAN+=("U $from $amount")
      continue
    fi
    to=$(((from + 1 + RANDOM % (WALLETS - 1)) % WALLETS))
    if ((r < 20)); then amount=$((10000000 + (RANDOM % 51) * 100000)); else amount=$(((RANDOM % 200 + 1) * 10000)); fi
    if ((amount > bal[from])); then
      bal[from]=$((bal[from] + amount))
      PLAN+=("U $from $amount")
    else
      bal[from]=$((bal[from] - amount)) bal[to]=$((bal[to] + amount))
      PLAN+=("T $from $to $amount")
    fi
  done
}

# ---- the service under test ---------------------------------------------------------------------

kill_service() { # kill_service REQUEST_INDEX
  local cid seen="not answering (starting up)"
  cid=$(docker compose ps -q "$SERVICE")
  [[ -n $cid ]] || fail "no $SERVICE container to kill"
  if load_metrics; then seen="$(recorded_metric) events recorded since its start"; fi
  docker kill -s KILL "$cid" >/dev/null
  KILLED=$((KILLED + 1))
  printf '      kill %d: docker kill -s KILL at request %d (%s)\n' "$KILLED" "$1" "$seen"
}

restart_service() { # restart_service REQUEST_INDEX
  local state
  state=$(docker inspect -f '{{.State.Status}}' "$(docker compose ps -aq "$SERVICE")")
  docker compose start "$SERVICE" >/dev/null 2>&1 || fail "docker compose start $SERVICE failed"
  printf '      restart %d: at request %d (container was %s)\n' "$KILLED" "$1" "$state"
}

consuming() { # the running service has recorded at least one event since its start
  load_metrics && (($(recorded_metric || true) + 0 > 0))
}

rnd() { RND=$((${SRANDOM:-$RANDOM} % $1)); } # RND: random in [0, $1), without a subshell

# chaos REQUEST_INDEX: the kill schedule of the crash run, called before each request.
#   armed    -> kill at request NEXT_KILL                     -> down
#   down     -> restart at request RESTART_AT                 -> resuming
#   resuming -> once it consumes again, arm a kill 0-5 later  -> armed
chaos() {
  local k=$1
  case $CHAOS in
    armed)
      ((k >= NEXT_KILL)) || return 0
      kill_service "$k"
      rnd 21; RESTART_AT=$((k + 5 + RND)) CHAOS=down ;;
    down)
      ((k >= RESTART_AT)) || return 0
      restart_service "$k"
      CHAOS=resuming
      ((KILLED < KILLS)) || CHAOS=off ;;
    resuming)
      consuming || return 0
      rnd 6; NEXT_KILL=$((k + RND)) CHAOS=armed
      printf '      the restarted service consumes again at request %d\n' "$k" ;;
  esac
}

# ---- one run of the plan ------------------------------------------------------------------------

# run_traffic NAME -> W_ID[], OP_ID[] (the ledger id of each request's top-up or transfer).
# The caller sets CHAOS (the kill schedule's state, or off) and PAUSE (seconds between requests).
run_traffic() {
  local name=$1 i k kind a b c token key
  local -a tokens=() numbers=()
  W_ID=() OP_ID=()
  local password # never printed
  password="crash-$(new_key)"
  for ((i = 0; i < WALLETS; i++)); do
    ledger POST /auth/register "{\"email\":\"crash.$RUN.$name.$i@example.com\",\"password\":\"$password\",\"fullName\":\"Crash $name $i\"}"
    [[ $STATUS == 201 ]] || fail "register user $i of the $name run (expected HTTP 201)"
    tokens[i]=$(field accessToken)
    ledger POST /wallets "" "${tokens[i]}"
    [[ $STATUS == 201 ]] || fail "open wallet $i of the $name run (expected HTTP 201)"
    W_ID[i]=$(field id) numbers[i]=$(field walletNumber)
  done
  ok "$WALLETS users registered, one wallet each"

  local start=$SECONDS
  for k in "${!PLAN[@]}"; do
    [[ $CHAOS == off ]] || chaos "$k"
    read -r kind a b c <<<"${PLAN[k]}"
    token=${tokens[a]} key=$(new_key)
    if [[ $kind == U ]]; then
      ledger POST "/wallets/${W_ID[a]}/top-ups" "{\"amount\":$b}" "$token" "$key"
    else
      ledger POST /transfers "{\"fromWalletId\":\"${W_ID[a]}\",\"toWalletNumber\":\"${numbers[b]}\",\"amount\":$c}" "$token" "$key"
    fi
    [[ $STATUS == 201 ]] || fail "request $k (${PLAN[k]}) of the $name run (expected HTTP 201)"
    OP_ID[k]=$(field id)
    (((k + 1) % 100 == 0)) && printf '      %d requests sent\n' "$((k + 1))"
    [[ $PAUSE == 0 ]] || sleep "$PAUSE"
  done
  [[ $CHAOS != down ]] || restart_service "$REQUESTS" # a kill near the end
  RUN_SECONDS=$((SECONDS - start))
  ((RUN_SECONDS < MAX_RUN_SECONDS)) \
    || fail "the $name run took ${RUN_SECONDS}s; above ${MAX_RUN_SECONDS}s its alerts can't be compared exactly"
  ok "$REQUESTS money requests (HTTP 201 each, each with its own Idempotency-Key) in ${RUN_SECONDS}s"
}

# signature FILE: this run's alerts, one per line, "rule wallet event amount details" with every
# id replaced by its request number (rK) or wallet number (wN), sorted. Also checks that each
# request made exactly one outbox event.
signature() {
  local out=$1 k i in="" ledger_id event_id
  local -A op_of=()
  : >"$WORK/map.sed"
  for i in "${!W_ID[@]}"; do
    in+="${in:+,}'${W_ID[i]}'"
    printf 's/%s/w%d/g\n' "${W_ID[i]}" "$i" >>"$WORK/map.sed"
  done
  for k in "${!OP_ID[@]}"; do
    op_of[${OP_ID[k]}]=$k
    printf 's/%s/r%d/g\n' "${OP_ID[k]}" "$k" >>"$WORK/map.sed"
  done
  ledger_sql "SELECT event_id, coalesce(value->'payload'->>'transferId', value->'payload'->>'topUpId')
              FROM outbox_events WHERE wallet_id IN ($in)" >"$WORK/events"
  local n=0
  while IFS='|' read -r event_id ledger_id; do
    [[ -n ${op_of[$ledger_id]:-} ]] || { BODY="event $event_id"; fail "an outbox event of this run matches no request"; }
    printf 's/%s/r%d/g\n' "$event_id" "${op_of[$ledger_id]}" >>"$WORK/map.sed"
    n=$((n + 1))
  done <"$WORK/events"
  expect_equal "$n" "$REQUESTS" "the ledger's outbox holds one event per request ($n)"
  risk_sql "SELECT rule || ' ' || wallet_id || ' ' || event_id || ' ' || amount || ' ' || details::text
            FROM alerts WHERE wallet_id IN ($in)" | sed -f "$WORK/map.sed" | LC_ALL=C sort >"$out"
  if grep -qE '[0-9a-f]{8}-[0-9a-f]{4}-' "$out"; then
    BODY=$(grep -E '[0-9a-f]{8}-[0-9a-f]{4}-' "$out" | head -n 3)
    fail "an alert of this run refers to an id outside it"
  fi
}

rule_counts() { # rule_counts FILE -> "LARGE_TRANSFER 3, TOPUP_THEN_DRAIN 9, VELOCITY 10"
  awk '{ c[$1]++ } END { for (r in c) printf "%s %d\n", r, c[r] }' "$1" | sort | paste -sd, - | sed 's/,/, /g'
}

# =================================================================================================

printf 'Crash/restart run: ledger %s, risk service %s, seed %s\n' "$LEDGER_URL" "$RISK_URL" "$SEED"

step "0. The stack is up and drained"
wait_for ledger_ready "wallet-ledger-api is ready"
wait_for risk_ready "wallet-risk-service is ready"
wait_for drained "backlog drained"
DLQ_BEFORE=$(dlq_records)
RUN="$(date +%s)$RANDOM"
make_plan
TOPUPS=$(printf '%s\n' "${PLAN[@]}" | grep -c '^U')
printf '      plan: %d requests (%d top-ups, %d transfers) among %d wallets\n' \
  "$REQUESTS" "$TOPUPS" "$((REQUESTS - TOPUPS))" "$WALLETS"

step "1. Clean run: the plan with no kills"
KILLED=0 CHAOS=off PAUSE=0
run_traffic clean
wait_for drained "backlog drained"
signature "$WORK/clean.alerts"
CLEAN_COUNTS=$(rule_counts "$WORK/clean.alerts")
ok "clean run alerts: $(wc -l <"$WORK/clean.alerts") ($CLEAN_COUNTS)"

step "2. Crash run: the same plan, killing the service $KILLS times"
CHAOS=off PAUSE=$((PACE_MS / 1000)).$(printf '%03d' $((PACE_MS % 1000)))
if ((KILLS > 0)); then rnd $((REQUESTS / 10 + 1)); NEXT_KILL=$((REQUESTS / 10 + RND)) CHAOS=armed; fi
run_traffic crash
expect_equal "$KILLED" "$KILLS" "the service was killed $KILLS times and restarted (CRASH_PACE_MS too low if fewer)"
wait_for risk_ready "wallet-risk-service is ready again"
wait_for drained "backlog drained"
signature "$WORK/crash.alerts"
CRASH_COUNTS=$(rule_counts "$WORK/crash.alerts")
ok "crash run alerts: $(wc -l <"$WORK/crash.alerts") ($CRASH_COUNTS)"

if ! diff "$WORK/clean.alerts" "$WORK/crash.alerts" >"$WORK/alerts.diff"; then
  STATUS="-" BODY=$(head -n 20 "$WORK/alerts.diff")
  fail "the crash run's alerts differ from the clean run's"
fi
ok "the crash run's alerts equal the clean run's, field by field (ids as request numbers)"

step "3. Every event processed exactly once, no alert duplicated"
OUTBOX=$(ledger_sql "SELECT count(*) FROM outbox_events")
IFS='|' read -r DISTINCT ROWS <<<"$(risk_sql "SELECT count(DISTINCT event_id), count(*) FROM processed_events")"
expect_equal "$DISTINCT" "$OUTBOX" "distinct processed eventIds = ledger outbox events ($OUTBOX)"
ledger_sql "SELECT event_id FROM outbox_events" | LC_ALL=C sort >"$WORK/outbox.ids"
risk_sql "SELECT event_id FROM processed_events" | LC_ALL=C sort >"$WORK/processed.ids"
if ! diff -q "$WORK/outbox.ids" "$WORK/processed.ids" >/dev/null; then
  STATUS="-" BODY="missing: $(LC_ALL=C comm -23 "$WORK/outbox.ids" "$WORK/processed.ids" | head -n 5 | paste -sd' ' -)
extra: $(LC_ALL=C comm -13 "$WORK/outbox.ids" "$WORK/processed.ids" | head -n 5 | paste -sd' ' -)"
  fail "processed_events and the outbox hold different eventIds"
fi
ok "the two sets of eventIds are identical"
DUP_ALERTS=$(risk_sql "SELECT count(*) FROM (SELECT 1 FROM alerts GROUP BY rule, event_id HAVING count(*) > 1) d")
expect_equal "$DUP_ALERTS" 0 "no (rule, eventId) has two alerts"
expect_equal "$(dlq_records)" "$DLQ_BEFORE" "no record written to the DLQ ($DLQ_BEFORE before and after)"

step "4. Republish already-processed records: nothing changes"
snapshot() {
  SNAP_EVENTS=$(risk_sql "SELECT count(*) || ' ' || md5(coalesce(string_agg(event_id::text, ',' ORDER BY event_id), '')) FROM processed_events")
  SNAP_ALERTS=$(risk_sql "SELECT count(*) || ' ' || md5(coalesce(string_agg(id::text || rule || event_id::text, ',' ORDER BY id), '')) FROM alerts")
  load_metrics || fail "GET /metrics"
  SNAP_RECORDED=$(recorded_metric)
  SNAP_DUPLICATE=$(duplicate_metric)
}
snapshot
BEFORE_EVENTS=$SNAP_EVENTS BEFORE_ALERTS=$SNAP_ALERTS BEFORE_RECORDED=$SNAP_RECORDED BEFORE_DUPLICATE=$SNAP_DUPLICATE
PARTITIONS=$(kafka kafka-topics.sh --describe --topic "$TOPIC" 2>/dev/null | grep -oE 'PartitionCount: *[0-9]+' | grep -oE '[0-9]+$')
: >"$WORK/batch"
for ((p = 0; p < PARTITIONS; p++)); do
  # --partition reads without a consumer group, so no offsets are committed anywhere.
  kafka kafka-console-consumer.sh --topic "$TOPIC" --partition "$p" --offset earliest \
    --max-messages "$REPUBLISH" --timeout-ms 5000 \
    --formatter-property print.key=true --formatter-property key.separator=$'\t' \
    >>"$WORK/batch" 2>/dev/null || true
done
BATCH=$(grep -c . "$WORK/batch" || true)
((BATCH > 0)) || fail "read no records to republish"
kafka kafka-console-producer.sh --topic "$TOPIC" \
  --reader-property parse.key=true --reader-property key.separator=$'\t' <"$WORK/batch" >/dev/null 2>&1 \
  || fail "republishing with kafka-console-producer failed"
ok "republished $BATCH already-processed records (up to $REPUBLISH from each of $PARTITIONS partitions, same keys)"
republish_handled() {
  load_metrics || return 1
  local dup=$(($(duplicate_metric) - BEFORE_DUPLICATE))
  BODY="duplicates counted since the republish: $dup of $BATCH"
  ((dup > BATCH)) && return 2
  ((dup == BATCH))
}
wait_for republish_handled "the service counted all $BATCH as duplicates"
wait_for drained "backlog drained"
snapshot
expect_equal "$SNAP_EVENTS" "$BEFORE_EVENTS" "processed_events unchanged (${SNAP_EVENTS%% *} rows, same ids)"
expect_equal "$SNAP_ALERTS" "$BEFORE_ALERTS" "alerts unchanged (${SNAP_ALERTS%% *} rows, same ids)"
expect_equal "$SNAP_RECORDED" "$BEFORE_RECORDED" "\"recorded\" metric unchanged ($SNAP_RECORDED)"

step "Counts"
printf '      seed                               %s\n' "$SEED"
printf '      money requests per run             %d (%d top-ups, %d transfers), %d wallets\n' "$REQUESTS" "$TOPUPS" "$((REQUESTS - TOPUPS))" "$WALLETS"
printf '      kills (SIGKILL) and restarts       %d\n' "$KILLED"
printf '      ledger outbox events (whole stack) %d\n' "$OUTBOX"
printf '      processed_events rows / distinct   %d / %d\n' "$ROWS" "$DISTINCT"
printf '      alerts, clean run                  %d (%s)\n' "$(wc -l <"$WORK/clean.alerts")" "$CLEAN_COUNTS"
printf '      alerts, crash run                  %d (%s)\n' "$(wc -l <"$WORK/crash.alerts")" "$CRASH_COUNTS"
printf '      alerts (whole stack)               %s\n' "${SNAP_ALERTS%% *}"
printf '      DLQ records                        %d\n' "$(dlq_records)"
printf '      duplicates after the last restart  %d (redelivered records it had to skip)\n' "$BEFORE_DUPLICATE"
printf '      republished duplicates             %d\n' "$BATCH"

printf '\nAll %d checks passed.\n' "$CHECKS"
