#!/usr/bin/env bash
# -----------------------------------------------------------------------------
# test-recovery-controller.sh — offline self-test for recovery-controller.sh,
# rollback.sh and route-a-status.sh.
#
# Uses PATH mocks for docker/ssh/curl/systemctl (never touches live services)
# and temporary fixtures before mktemp. Verifies:
#   * healthy -> PASS, no action
#   * 3 consecutive failures -> exactly 1 restart (rank0 down / worker down / health 500)
#   * OnFailure records only (no action) and concurrent timer/OnFailure during an
#     action: one actor restarts, the other observes (active lease / busy-skip)
#   * lock busy-skip exit 0
#   * rollback in progress (active lease) -> timer records and does not act
#   * min restart interval 600s cooldown blocks a second restart
#   * global breaker 3 actions/hour + 3 failed recovery actions -> NEEDS_OPERATOR
#     and no 4th action; --reset clears NEEDS_OPERATOR
#   * expired lease reclaimed safely and action proceeds
#   * AUTO_HEAL default 24h observation window (first_enabled_epoch/observe_until_epoch,
#     no action before expiry, eligible after expiry), AUTO_HEAL=1 override,
#     AUTO_HEAL=0 observe-only; old stack active -> ROLLED_BACK, maintenance window
#   * /metrics requests_running/requests_waiting evidence in HEALTH_SUMMARY/events
#     (with in-process API key auth fallback, never printed); metrics unavailable => unhealthy
#   * disabled/masked unit observe, corrupt state JSON reset, action timeout,
#     kill -9 helper lease expiry takeover (no duplicate action), rollback failure -> NEEDS_OPERATOR
#   * rollback.sh --dry-run writes nothing; real rollback stops/disables recovery timer,
#     writes ROLLBACKING/ROLLED_BACK/NEEDS_OPERATOR state, backs up + installs drop-in,
#     shares the lock (busy-skip / active lease skip / RECOVERY_LOCK_HELD=1 caller allowed)
#   * route-a-status.sh shows phase/recent events/next action/observe window and exit codes
# -----------------------------------------------------------------------------
set -uo pipefail

DEPLOY_DIR="$(cd -- "$(dirname -- "$(readlink -f "$0")")/.." && pwd -P)"
CONTROLLER="$DEPLOY_DIR/scripts/recovery-controller.sh"
ROLLBACK="$DEPLOY_DIR/rollback.sh"
STATUS="$DEPLOY_DIR/scripts/route-a-status.sh"
TMP="$(mktemp -d "${TMPDIR:-/tmp}/test-controller.XXXXXX")" || exit 1
KEEP="${TEST_KEEP:-0}"
cleanup() {
  if [[ "$KEEP" == "1" ]]; then
    echo "kept test dir: $TMP"
  else
    rm -rf "$TMP"
  fi
}
trap cleanup EXIT

MOCK="$TMP/mockbin"
FIX="$TMP/fix"
MSTATE="$TMP/mockstate"
MCALLS="$TMP/mock.calls"
OUT="$TMP/output.log"
mkdir -p "$MOCK" "$FIX/scripts" "$MSTATE"

FAILURES=0
CASE=""
pass() { printf 'PASS %s: %s\n' "$CASE" "$1"; }
fail() {
  printf 'FAIL %s: %s\n' "$CASE" "$1" >&2
  FAILURES=$((FAILURES + 1))
}
assert_eq() {
  local expected="$1" actual="$2" label="${3:-value}"
  [[ "$actual" == "$expected" ]] && pass "$label=$actual" || fail "$label expected $expected, got $actual"
}
assert_grep() {
  local pattern="$1" file="$2" label="${3:-$1}"
  grep -q -- "$pattern" "$file" 2>/dev/null && pass "found $label" || fail "missing $label (pattern: $pattern)"
}
assert_not_grep() {
  local pattern="$1" file="$2" label="${3:-$1}"
  if grep -q -- "$pattern" "$file" 2>/dev/null; then
    fail "unexpected $label (pattern: $pattern)"
  else
    pass "absent $label"
  fi
}

if ! python3 -c 'print(1)' >/dev/null 2>&1; then
  if command -v python >/dev/null 2>&1; then
    printf '#!/usr/bin/env bash\nexec python "$@"\n' >"$MOCK/python3"
    chmod +x "$MOCK/python3"
  fi
fi

cat >"$MOCK/systemctl" <<'MOCK_SYSTEMCTL'
#!/usr/bin/env bash
printf 'systemctl %s\n' "$*" >>"$MOCK_CALLS"
sub="${1:-}"
case "$sub" in
  is-active)
    svc="${2:-}"
    if [[ "$svc" == "dsv41-flash-uncensored.service" ]]; then
      v="$(cat "$MOCK_STATE/old.active" 2>/dev/null || echo inactive)"
    else
      v="$(cat "$MOCK_STATE/new.active" 2>/dev/null || echo active)"
    fi
    echo "$v"
    [[ "$v" == "active" ]] && exit 0 || exit 3
    ;;
  is-enabled)
    v="$(cat "$MOCK_STATE/new.enabled" 2>/dev/null || echo enabled)"
    echo "$v"
    [[ "$v" == "enabled" ]] && exit 0 || exit 1
    ;;
  show)
    echo "ActiveState=$(cat "$MOCK_STATE/new.active_state" 2>/dev/null || echo active)"
    echo "SubState=$(cat "$MOCK_STATE/new.substate" 2>/dev/null || echo exited)"
    echo "Job=$(cat "$MOCK_STATE/new.job" 2>/dev/null || true)"
    exit 0
    ;;
  restart)
    count=0
    [[ -f "$MOCK_STATE/restart.count" ]] && count="$(cat "$MOCK_STATE/restart.count")"
    echo $((count + 1)) >"$MOCK_STATE/restart.count"
    if [[ -n "${MOCK_RESTART_WAIT_FILE:-}" ]]; then
      deadline=$(( SECONDS + ${MOCK_RESTART_WAIT_TIMEOUT:-90} ))
      while [[ ! -f "$MOCK_RESTART_WAIT_FILE" ]] && (( SECONDS < deadline )); do
        sleep 0.2
      done
    fi
    sleep "${MOCK_RESTART_SLEEP:-0}"
    if [[ "${MOCK_RESTART_HEALS:-0}" == "1" ]]; then
      echo true >"$MOCK_STATE/rank0.running"
      echo true >"$MOCK_STATE/worker.running"
      echo 200 >"$MOCK_STATE/health.code"
      echo '{"status":"ok"}' >"$MOCK_STATE/health.body"
    fi
    exit "${MOCK_RESTART_RC:-0}"
    ;;
  start)
    svc="${2:-}"
    if [[ "$svc" == "dsv41-flash-uncensored.service" ]]; then
      if [[ "${MOCK_OLD_START_RC:-0}" != "0" ]]; then
        exit "${MOCK_OLD_START_RC}"
      fi
      echo active >"$MOCK_STATE/old.active"
    else
      echo active >"$MOCK_STATE/new.active"
    fi
    exit 0
    ;;
  stop|disable|daemon-reload|enable)
    if [[ -n "${MOCK_SYSTEMCTL_STOP_FAIL_TIMER:-}" && "$1" == "stop" && "${2:-}" == "$MOCK_SYSTEMCTL_STOP_FAIL_TIMER" ]]; then
      exit 1
    fi
    exit 0
    ;;
esac
exit 0
MOCK_SYSTEMCTL

cat >"$MOCK/docker" <<'MOCK_DOCKER'
#!/usr/bin/env bash
printf 'docker %s\n' "$*" >>"$MOCK_CALLS"
if [[ "${1:-}" == "inspect" ]]; then
  cat "$MOCK_STATE/rank0.running" 2>/dev/null || echo true
fi
if [[ "${1:-}" == "ps" ]]; then
  exit 0
fi
exit 0
MOCK_DOCKER

cat >"$MOCK/ssh" <<'MOCK_SSH'
#!/usr/bin/env bash
printf 'ssh %s\n' "$*" >>"$MOCK_CALLS"
cmd=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    -o) shift 2 ;;
    -o*) shift ;;
    *@*) shift; cmd="$*"; break ;;
    *) shift ;;
  esac
done
case "$cmd" in
  *"docker inspect"*) cat "$MOCK_STATE/worker.running" 2>/dev/null || echo true ;;
  *) exit 0 ;;
esac
exit 0
MOCK_SSH

cat >"$MOCK/curl" <<'MOCK_CURL'
#!/usr/bin/env bash
printf 'curl' >>"$MOCK_CALLS"
for log_arg in "$@"; do
  case "$log_arg" in
    Authorization:*) printf ' Authorization:[redacted]' >>"$MOCK_CALLS" ;;
    *) printf ' %s' "$log_arg" >>"$MOCK_CALLS" ;;
  esac
done
printf '\n' >>"$MOCK_CALLS"
with_code=0
url=""
auth=0
for arg in "$@"; do
  case "$arg" in
    -w) with_code=1 ;;
    Authorization:*) auth=1 ;;
    http://*) url="$arg" ;;
  esac
done
body='{}'
code="200"
case "$url" in
  */health)
    code="$(cat "$MOCK_STATE/health.code" 2>/dev/null || echo 200)"
    body="$(cat "$MOCK_STATE/health.body" 2>/dev/null || echo '{"status":"ok"}')"
    ;;
  */metrics)
    if [[ "${MOCK_METRICS_AUTH:-0}" == "1" && "$auth" != "1" ]]; then
      code="401"
      body='{"error":"unauthorized"}'
    else
      code="$(cat "$MOCK_STATE/metrics.code" 2>/dev/null || echo 200)"
      if [[ -f "$MOCK_STATE/metrics.body" ]]; then
        body="$(cat "$MOCK_STATE/metrics.body")"
      else
        body=$'tensorfold:requests_running 0\ntensorfold:requests_waiting 0\n'
      fi
    fi
    ;;
esac
if (( with_code )); then
  printf '%s\n%s\n' "$body" "$code"
else
  printf '%s\n' "$body"
fi
exit 0
MOCK_CURL
chmod +x "$MOCK/systemctl" "$MOCK/docker" "$MOCK/ssh" "$MOCK/curl"
# Use the python3 shim (when needed) for this test script's own JSON helpers too.
export PATH="$MOCK:$PATH"

# Static fixture worker config; fake rollback.sh (used only by AUTO_ROLLBACK tests).
cat >"$FIX/scripts/local.sh" <<'LOCAL_SH'
WORKER="root@worker1.test"
WORKER2="root@worker2.test"
WORKER3="root@worker3.test"
LOCAL_SH
cat >"$FIX/rollback.sh" <<'FAKE_ROLLBACK'
#!/usr/bin/env bash
printf 'rollback.sh %s RECOVERY_LOCK_HELD=%s\n' "$*" "${RECOVERY_LOCK_HELD:-0}" >>"$MOCK_CALLS"
if [[ "${MOCK_ROLLBACK_OK:-0}" == "1" ]]; then
  echo active >"$MOCK_STATE/old.active"
fi
exit "${MOCK_ROLLBACK_RC:-0}"
FAKE_ROLLBACK
chmod +x "$FIX/rollback.sh"

reset_fixture() {
  rm -rf "$FIX/state" "$FIX/logs" "$MSTATE"
  mkdir -p "$FIX/state" "$FIX/logs" "$MSTATE"
  : >"$MCALLS"
  : >"$OUT"
  echo true >"$MSTATE/rank0.running"
  echo true >"$MSTATE/worker.running"
  echo 200 >"$MSTATE/health.code"
  echo '{"status":"ok"}' >"$MSTATE/health.body"
  echo 200 >"$MSTATE/metrics.code"
  printf 'tensorfold:requests_running 0\ntensorfold:requests_waiting 0\n' >"$MSTATE/metrics.body"
  printf 'SECRET_METRICS_KEY_XYZ\n' >"$TMP/metrics-api-key"
  chmod 600 "$TMP/metrics-api-key" 2>/dev/null || true
  echo inactive >"$MSTATE/old.active"
  echo enabled >"$MSTATE/new.enabled"
  echo active >"$MSTATE/new.active"
  echo active >"$MSTATE/new.active_state"
  echo exited >"$MSTATE/new.substate"
  : >"$MSTATE/new.job"
  rm -f "$MSTATE/restart.count"
  rm -f "$TMP/restart.release"
}

# Hold the production lock primitive (flock when available, else the mkdir fallback) so the busy-skip
# paths are exercised on both Linux hosts and Git Bash test hosts.
hold_lock_begin() {
  local lock="${1:-$FIX/state/recovery.lock}"
  HOLD_PID=""
  if command -v flock >/dev/null 2>&1; then
    rm -f "$TMP/lock.ready" "$TMP/lock.release"
    ( exec 9>>"$lock"; flock 9; : >"$TMP/lock.ready"; while [[ ! -f "$TMP/lock.release" ]]; do sleep 0.05; done ) &
    HOLD_PID=$!
    local i=0
    while [[ ! -f "$TMP/lock.ready" ]] && (( i < 100 )); do sleep 0.05; i=$((i + 1)); done
  else
    mkdir -p "${lock}.d"
  fi
}

hold_lock_end() {
  if [[ -n "${HOLD_PID:-}" ]]; then
    : >"$TMP/lock.release"
    wait "$HOLD_PID" 2>/dev/null || true
    HOLD_PID=""
  fi
  rm -f "$TMP/lock.ready" "$TMP/lock.release"
  rmdir "$FIX/state/recovery.lock.d" 2>/dev/null || true
  if [[ -n "${RB:-}" ]]; then rmdir "$RB/state/recovery.lock.d" 2>/dev/null || true; fi
}

# Run recovery-controller.sh with mock PATH + fixture. Sets RC.
# Usage: [ENV=VAL ...] run_ctl <--timer|--on-failure|--reset>
run_ctl() {
  local mode="${1:?mode required}"
  local out_file="${CTL_OUT:-$OUT}"
  local auto_mode="${AUTO_HEAL:-${CTL_AUTO_HEAL:-1}}"
  local -a auto_env=()

  if [[ "$auto_mode" == "UNSET" ]]; then
    auto_env=(-u AUTO_HEAL)
  else
    auto_env=(AUTO_HEAL="$auto_mode")
  fi
  shift || true
  env "${auto_env[@]}" \
    PATH="$MOCK:$PATH" \
    MOCK_STATE="$MSTATE" MOCK_CALLS="$MCALLS" \
    RECOVERY_ROOT="$FIX" \
    RECOVERY_STATE_DIR="$FIX/state" \
    RECOVERY_LOG_DIR="$FIX/logs" \
    RECOVERY_STATE_FILE="$FIX/state/recovery.json" \
    RECOVERY_LOCK_FILE="$FIX/state/recovery.lock" \
    RECOVERY_EVENTS_FILE="$FIX/logs/recovery-events.jsonl" \
    RECOVERY_MAINTENANCE_FILE="$FIX/state/maintenance.until" \
    RECOVERY_CONTAINER_NAME="dsv41-route-a-tf" \
    RECOVERY_SERVICE="dsv41-route-a.service" \
    RECOVERY_OLD_SERVICE="dsv41-flash-uncensored.service" \
    RECOVERY_PORT="18888" \
    RECOVERY_API_KEY_FILE="${RECOVERY_API_KEY_FILE:-$TMP/metrics-api-key}" \
    RECOVERY_CHECK_TIMEOUT=2 RECOVERY_SSH_TIMEOUT=2 \
    RECOVERY_OBSERVE_SECONDS="${RECOVERY_OBSERVE_SECONDS:-86400}" \
    RECOVERY_FAILURE_THRESHOLD="${RECOVERY_FAILURE_THRESHOLD:-3}" \
    RECOVERY_MAX_RECOVERY_FAILURES="${RECOVERY_MAX_RECOVERY_FAILURES:-3}" \
    RECOVERY_MAX_ACTIONS_PER_HOUR="${RECOVERY_MAX_ACTIONS_PER_HOUR:-3}" \
    RECOVERY_MIN_RESTART_INTERVAL="${RECOVERY_MIN_RESTART_INTERVAL:-600}" \
    RECOVERY_RESTART_TIMEOUT="${RECOVERY_RESTART_TIMEOUT:-60}" \
    RECOVERY_ROLLBACK_TIMEOUT="${RECOVERY_ROLLBACK_TIMEOUT:-60}" \
    "$@" \
    bash "$CONTROLLER" "$mode" >"$out_file" 2>&1
  RC=$?
}

restart_count() {
  if [[ -f "$MSTATE/restart.count" ]]; then
    cat "$MSTATE/restart.count"
  else
    echo 0
  fi
}

state_get() {
  python3 - "$FIX/state/recovery.json" "$1" <<'PY' 2>/dev/null || true
import json
import sys
try:
    with open(sys.argv[1], encoding="utf-8") as fh:
        doc = json.load(fh)
except Exception:
    sys.exit(0)
value = doc.get(sys.argv[2], "")
if isinstance(value, (dict, list)):
    print(json.dumps(value))
else:
    print(value)
PY
}

write_state_json() {
  cat >"$FIX/state/recovery.json"
}

events_grep() {
  assert_grep "$1" "$FIX/logs/recovery-events.jsonl" "${2:-$1}"
}

# ---------------------------------------------------------------------------
CASE="healthy"
reset_fixture
run_ctl --timer
assert_eq 0 "$RC" "exit code"
assert_eq 0 "$(restart_count)" "restart count"
assert_eq "HEALTHY" "$(state_get phase)" "phase"
assert_grep "PASS: healthy" "$OUT" "healthy output"
if python3 - "$FIX/state/recovery.json" <<'PY'
import json, sys, time
doc = json.load(open(sys.argv[1], encoding="utf-8"))
now = int(time.time())
hb = int(doc.get("last_heartbeat_epoch", 0))
assert hb > now - 60, hb
assert int(doc.get("last_success_epoch", 0)) > now - 60, doc.get("last_success_epoch")
PY
then pass "healthy state records fresh heartbeat + last_success_epoch"; else fail "heartbeat fields missing/stale"; fi

CASE="three-failures-one-restart-rank0"
reset_fixture
echo false >"$MSTATE/rank0.running"
run_ctl --timer
assert_eq 1 "$RC" "run1 exit"
assert_eq 0 "$(restart_count)" "run1 restarts"
assert_eq "DEGRADED" "$(state_get phase)" "run1 phase"
assert_eq 1 "$(state_get consecutive_failures)" "run1 failures"
run_ctl --timer
assert_eq 1 "$RC" "run2 exit"
assert_eq 0 "$(restart_count)" "run2 restarts"
assert_eq 2 "$(state_get consecutive_failures)" "run2 failures"
MOCK_RESTART_HEALS=1 run_ctl --timer
assert_eq 0 "$RC" "run3 exit"
assert_eq 1 "$(restart_count)" "run3 restarts"
assert_eq "HEALTHY" "$(state_get phase)" "run3 phase"
assert_eq 0 "$(state_get consecutive_failures)" "run3 failures"
events_grep '"event":"action_start"'
events_grep '"event":"action_success"'
assert_eq "enabled" "$(state_get auto_heal_mode)" "AUTO_HEAL=1 override mode"
assert_eq "False" "$(state_get observing)" "AUTO_HEAL=1 observing false"
first_epoch="$(state_get first_enabled_epoch)"
until_epoch="$(state_get observe_until_epoch)"
if [[ "$first_epoch" =~ ^[0-9]+$ && "$until_epoch" =~ ^[0-9]+$ ]] && (( first_epoch > 0 && until_epoch - first_epoch == 86400 )); then
  pass "observation window fields recorded (first_enabled + 86400)"
else
  fail "observation window fields wrong: first=$first_epoch until=$until_epoch"
fi
assert_grep '"requests_running":0,"requests_waiting":0' "$FIX/logs/recovery-events.jsonl" "events include requests evidence fields"

CASE="three-failures-one-restart-worker"
reset_fixture
echo false >"$MSTATE/worker.running"
run_ctl --timer
assert_grep "down=rank1" "$OUT" "worker down evidence"
run_ctl --timer
assert_eq 0 "$(restart_count)" "no restart before 3 failures"
MOCK_RESTART_HEALS=1 run_ctl --timer
assert_eq 1 "$(restart_count)" "one restart after 3 failures"
assert_eq "HEALTHY" "$(state_get phase)" "phase"

CASE="three-failures-one-restart-health500"
reset_fixture
echo 500 >"$MSTATE/health.code"
echo '{"status":"degraded"}' >"$MSTATE/health.body"
run_ctl --timer
run_ctl --timer
assert_eq 0 "$(restart_count)" "no restart before 3 failures"
MOCK_RESTART_HEALS=1 run_ctl --timer
assert_eq 1 "$(restart_count)" "one restart after 3 failures"
assert_eq "HEALTHY" "$(state_get phase)" "phase"

# --- OnFailure records only -------------------------------------------------
CASE="onfailure-records-only"
reset_fixture
run_ctl --on-failure
assert_eq 0 "$RC" "exit code"
assert_eq 0 "$(restart_count)" "no restart"
assert_eq 1 "$(state_get onfailure_events)" "onfailure_events"
assert_eq "DEGRADED" "$(state_get phase)" "phase"
events_grep '"event":"onfailure_recorded"'

# --- concurrent timer + OnFailure during a slow action ----------------------
CASE="concurrent-during-action"
reset_fixture
echo false >"$MSTATE/rank0.running"
run_ctl --timer
run_ctl --timer
# Third check triggers a slow restart; while it runs, fire another timer and OnFailure.
( CTL_OUT="$TMP/bg.out" MOCK_RESTART_HEALS=1 MOCK_RESTART_WAIT_FILE="$TMP/restart.release" run_ctl --timer ) &
bgpid=$!
deadline=$(( $(date +%s) + ${TEST_EVENT_WAIT_TIMEOUT:-60} ))
until grep -q '"event":"action_start"' "$FIX/logs/recovery-events.jsonl" 2>/dev/null; do
  if (( $(date +%s) >= deadline )); then
    break
  fi
  sleep 0.2
done
assert_grep '"event":"action_start"' "$FIX/logs/recovery-events.jsonl" "action_start before concurrency"
run_ctl --timer
assert_eq 0 "$RC" "concurrent timer exit"
assert_grep "observe-only (active lease" "$OUT" "concurrent timer observes lease"
events_grep '"event":"lease_active_skip"'
run_ctl --on-failure
assert_eq 0 "$RC" "concurrent onfailure exit"
events_grep '"event":"onfailure_recorded"'
touch "$TMP/restart.release"
wait "$bgpid"
bgrc=$?
assert_eq 0 "$bgrc" "background action exit"
assert_eq 1 "$(restart_count)" "exactly one restart"
assert_eq "HEALTHY" "$(state_get phase)" "phase after action"
assert_eq 1 "$(state_get onfailure_events)" "onfailure recorded during action"

# --- lock busy-skip ---------------------------------------------------------
CASE="lock-busy-skip"
reset_fixture
hold_lock_begin
run_ctl --on-failure
assert_eq 0 "$RC" "exit code"
assert_grep "busy-skip" "$OUT" "busy-skip message"
events_grep '"event":"busy_skip"'
assert_eq 0 "$(restart_count)" "no restart"
hold_lock_end

# --- rollback in progress (active lease) ------------------------------------
CASE="rollback-in-progress-lease"
reset_fixture
echo false >"$MSTATE/rank0.running"
write_state_json <<JSON
{"phase":"ROLLBACKING","consecutive_failures":3,"actions_last_hour":[],
 "active_lease":{"owner":"rollback","pid":4242,"started_epoch":$(date +%s),"expires_epoch":$(($(date +%s) + 600)),"action":"rollback"}}
JSON
run_ctl --timer
assert_eq 0 "$RC" "exit code"
assert_eq 0 "$(restart_count)" "no restart during rollback"
assert_grep "observe-only (active lease" "$OUT" "lease observe message"
events_grep '"event":"lease_active_skip"'

# --- min restart interval (600s) cooldown -----------------------------------
CASE="min-interval-cooldown"
reset_fixture
echo false >"$MSTATE/rank0.running"
run_ctl --timer
run_ctl --timer
run_ctl --timer
assert_eq 2 "$RC" "first failed action exit"
assert_eq 1 "$(restart_count)" "one restart"
assert_eq "COOLDOWN" "$(state_get phase)" "phase after failed action"
next_epoch="$(state_get next_action_epoch)"
now="$(date +%s)"
if [[ "$next_epoch" =~ ^[0-9]+$ ]] && (( next_epoch > now + 500 && next_epoch <= now + 600 )); then
  pass "next_action_epoch ~= last_action+600"
else
  fail "next_action_epoch expected ~+600, got $next_epoch (now=$now)"
fi
run_ctl --timer
assert_eq 1 "$RC" "cooldown run exit"
assert_eq 1 "$(restart_count)" "cooldown blocks second restart"

# --- global breaker 3/h + NEEDS_OPERATOR after 3 failed actions -------------
CASE="breaker-and-needs-operator"
reset_fixture
echo false >"$MSTATE/rank0.running"
RECOVERY_MIN_RESTART_INTERVAL=0 run_ctl --timer
RECOVERY_MIN_RESTART_INTERVAL=0 run_ctl --timer
RECOVERY_MIN_RESTART_INTERVAL=0 run_ctl --timer
assert_eq 2 "$RC" "action1 failed exit"
assert_eq 1 "$(restart_count)" "restart 1"
assert_eq 1 "$(state_get consecutive_recovery_failures)" "recovery failures 1"
RECOVERY_MIN_RESTART_INTERVAL=0 run_ctl --timer
assert_eq 2 "$RC" "action2 failed exit"
assert_eq 2 "$(restart_count)" "restart 2"
RECOVERY_MIN_RESTART_INTERVAL=0 run_ctl --timer
assert_eq 2 "$RC" "action3 failed exit"
assert_eq 3 "$(restart_count)" "restart 3"
assert_eq "NEEDS_OPERATOR" "$(state_get phase)" "phase NEEDS_OPERATOR"
assert_eq 3 "$(state_get consecutive_recovery_failures)" "recovery failures 3"
RECOVERY_MIN_RESTART_INTERVAL=0 run_ctl --timer
assert_eq 2 "$RC" "4th run exit"
assert_eq 3 "$(restart_count)" "no 4th action"
assert_grep "NEEDS_OPERATOR" "$OUT" "NEEDS_OPERATOR output"
python3 - "$FIX/state/recovery.json" <<'PY'
import json
import sys
doc = json.load(open(sys.argv[1], encoding="utf-8"))
assert len(doc["actions_last_hour"]) == 3, doc["actions_last_hour"]
PY
if [[ $? -eq 0 ]]; then pass "actions_last_hour has 3 entries"; else fail "actions_last_hour wrong"; fi
run_ctl --reset
assert_eq 0 "$RC" "reset exit"
assert_eq "HEALTHY" "$(state_get phase)" "reset phase"
assert_eq 0 "$(state_get consecutive_recovery_failures)" "reset recovery failures"
events_grep '"event":"reset"'
if python3 - "$FIX/state/recovery.json" <<'PY'
import json, sys
doc = json.load(open(sys.argv[1], encoding="utf-8"))
assert doc.get("last_action_ts") == 0, doc.get("last_action_ts")
assert doc.get("last_action_kind") == "", doc.get("last_action_kind")
assert int(doc.get("last_restart_epoch", 0)) == 0, doc.get("last_restart_epoch")
assert int(doc.get("last_rollback_epoch", 0)) == 0, doc.get("last_rollback_epoch")
PY
then pass "reset clears action metadata consistently"; else fail "reset left inconsistent action fields"; fi

# --- global breaker with recent actions (no action) -------------------------
CASE="hourly-circuit-breaker"
reset_fixture
echo false >"$MSTATE/rank0.running"
now="$(date +%s)"
write_state_json <<JSON
{"phase":"DEGRADED","consecutive_failures":2,"consecutive_recovery_failures":0,
 "actions_last_hour":[$(($now - 300)),$(($now - 200)),$(($now - 100))],
 "last_action_ts":$(($now - 100)),"last_action_kind":"restart"}
JSON
run_ctl --timer
assert_eq 1 "$RC" "breaker exit"
assert_eq 0 "$(restart_count)" "breaker blocks action"
assert_eq "COOLDOWN" "$(state_get phase)" "phase COOLDOWN"
assert_grep "circuit breaker open" "$OUT" "breaker output"
events_grep '"event":"circuit_open"'

# --- lease expiry takeover --------------------------------------------------
CASE="lease-expiry-takeover"
reset_fixture
echo false >"$MSTATE/rank0.running"
now="$(date +%s)"
write_state_json <<JSON
{"phase":"RECOVERING","consecutive_failures":2,"consecutive_recovery_failures":0,
 "actions_last_hour":[],"last_action_ts":0,
 "active_lease":{"owner":"controller","pid":99999,"started_epoch":$(($now - 700)),"expires_epoch":$(($now - 100)),"action":"restart"}}
JSON
MOCK_RESTART_HEALS=1 run_ctl --timer
assert_eq 0 "$RC" "exit code"
assert_eq 1 "$(restart_count)" "action proceeds after reclaim"
assert_eq "HEALTHY" "$(state_get phase)" "phase"
events_grep '"event":"lease_reclaimed"'
events_grep '"event":"action_success"'

# --- AUTO_HEAL=0 observe-only ------------------------------------------------
CASE="auto-heal-off"
reset_fixture
echo false >"$MSTATE/rank0.running"
AUTO_HEAL=0 run_ctl --timer
AUTO_HEAL=0 run_ctl --timer
AUTO_HEAL=0 run_ctl --timer
assert_eq 1 "$RC" "exit code"
assert_eq 0 "$(restart_count)" "no action when AUTO_HEAL=0"
assert_grep "AUTO_HEAL=0 observe-only" "$OUT" "observe-only output"
assert_eq "DEGRADED" "$(state_get phase)" "phase"

# --- old stack active -> ROLLED_BACK observe only ----------------------------
CASE="rolled-back-old-active"
reset_fixture
echo false >"$MSTATE/rank0.running"
echo active >"$MSTATE/old.active"
run_ctl --timer
assert_eq 0 "$RC" "exit code"
assert_eq 0 "$(restart_count)" "no restart over rollback"
assert_eq "ROLLED_BACK" "$(state_get phase)" "phase"
events_grep '"event":"rolled_back"'

# --- cleanly stopped unit (systemctl stop) is never auto-restarted -----------
CASE="unit-inactive-stopped"
reset_fixture
echo inactive >"$MSTATE/new.active_state"
echo dead >"$MSTATE/new.substate"
echo false >"$MSTATE/rank0.running"
run_ctl --timer
assert_eq 0 "$RC" "exit code"
assert_eq 0 "$(restart_count)" "no restart while stopped"
assert_grep "inactive/stopped" "$OUT" "inactive observe message"
assert_eq "DEGRADED" "$(state_get phase)" "phase"

# --- maintenance window observe-only ----------------------------------------
CASE="maintenance-window"
reset_fixture
echo false >"$MSTATE/rank0.running"
echo "$(($(date +%s) + 600))" >"$FIX/state/maintenance.until"
run_ctl --timer
assert_eq 0 "$RC" "exit code"
assert_eq 0 "$(restart_count)" "no action during maintenance"
assert_grep "observe-only (maintenance" "$OUT" "maintenance output"

# --- AUTO_ROLLBACK path ------------------------------------------------------
CASE="auto-rollback"
reset_fixture
echo false >"$MSTATE/rank0.running"
RECOVERY_MIN_RESTART_INTERVAL=0 RECOVERY_MAX_ACTIONS_PER_HOUR=10 AUTO_ROLLBACK=1 MOCK_ROLLBACK_OK=1 run_ctl --timer
RECOVERY_MIN_RESTART_INTERVAL=0 RECOVERY_MAX_ACTIONS_PER_HOUR=10 AUTO_ROLLBACK=1 MOCK_ROLLBACK_OK=1 run_ctl --timer
RECOVERY_MIN_RESTART_INTERVAL=0 RECOVERY_MAX_ACTIONS_PER_HOUR=10 AUTO_ROLLBACK=1 MOCK_ROLLBACK_OK=1 run_ctl --timer
RECOVERY_MIN_RESTART_INTERVAL=0 RECOVERY_MAX_ACTIONS_PER_HOUR=10 AUTO_ROLLBACK=1 MOCK_ROLLBACK_OK=1 run_ctl --timer
RECOVERY_MIN_RESTART_INTERVAL=0 RECOVERY_MAX_ACTIONS_PER_HOUR=10 AUTO_ROLLBACK=1 MOCK_ROLLBACK_OK=1 run_ctl --timer
RECOVERY_MIN_RESTART_INTERVAL=0 RECOVERY_MAX_ACTIONS_PER_HOUR=10 AUTO_ROLLBACK=1 MOCK_ROLLBACK_OK=1 run_ctl --timer
assert_eq 0 "$RC" "rollback run exit"
if grep -q "rollback.sh" "$MCALLS"; then pass "rollback.sh called"; else fail "rollback.sh not called"; fi
assert_grep "RECOVERY_LOCK_HELD=1" "$MCALLS" "rollback called with lock-held marker"
assert_eq "ROLLED_BACK" "$(state_get phase)" "phase after rollback"
events_grep '"event":"action_success"'

# --- AUTO_HEAL default 24h observe window (F1) -------------------------------
CASE="observe-window-default"
reset_fixture
echo false >"$MSTATE/rank0.running"
CTL_AUTO_HEAL=UNSET run_ctl --timer
assert_eq 1 "$RC" "run1 exit"
assert_eq 1 "$(state_get consecutive_failures)" "run1 failures"
CTL_AUTO_HEAL=UNSET run_ctl --timer
assert_eq 1 "$RC" "run2 exit"
CTL_AUTO_HEAL=UNSET run_ctl --timer
assert_eq 1 "$RC" "run3 exit (threshold reached but observing)"
assert_eq 0 "$(restart_count)" "no restart inside observe window"
assert_eq "observe" "$(state_get auto_heal_mode)" "mode observe"
assert_eq "True" "$(state_get observing)" "observing true"
assert_eq "DEGRADED" "$(state_get phase)" "phase DEGRADED"
first_epoch="$(state_get first_enabled_epoch)"
until_epoch="$(state_get observe_until_epoch)"
now="$(date +%s)"
if [[ "$first_epoch" =~ ^[0-9]+$ && "$until_epoch" =~ ^[0-9]+$ ]] &&
  (( first_epoch > 0 && until_epoch - first_epoch == 86400 && until_epoch > now )); then
  pass "default observe window is first_enabled + 86400"
else
  fail "observe window wrong: first=$first_epoch until=$until_epoch now=$now"
fi
assert_grep "AUTO_HEAL=observe observe-only" "$OUT" "observe-only message"
assert_grep "observation window remaining" "$OUT" "remaining time message"
events_grep '"event":"observe_only"'
CTL_AUTO_HEAL=observe run_ctl --timer
assert_eq 1 "$RC" "explicit AUTO_HEAL=observe exit"
assert_eq 0 "$(restart_count)" "still no restart"

CASE="observe-window-expiry"
reset_fixture
echo false >"$MSTATE/rank0.running"
now="$(date +%s)"
write_state_json <<JSON
{"phase":"DEGRADED","consecutive_failures":3,"consecutive_recovery_failures":0,
 "actions_last_hour":[],"last_action_ts":0,
 "first_enabled_epoch":$(($now - 90000)),"observe_until_epoch":$(($now - 100)),
 "auto_heal_mode":"observe","observing":true}
JSON
CTL_AUTO_HEAL=observe MOCK_RESTART_HEALS=1 run_ctl --timer
assert_eq 0 "$RC" "post-expiry action exit"
assert_eq 1 "$(restart_count)" "post-expiry restart allowed"
assert_eq "HEALTHY" "$(state_get phase)" "post-expiry phase"
assert_eq "False" "$(state_get observing)" "observing cleared after expiry"
events_grep '"event":"action_success"'

# --- /metrics requests evidence (F6) -----------------------------------------
CASE="requests-evidence"
reset_fixture
echo false >"$MSTATE/rank0.running"
printf 'tensorfold:requests_running 3\ntensorfold:requests_waiting 1\n' >"$MSTATE/metrics.body"
MOCK_METRICS_AUTH=1 run_ctl --timer
assert_eq 1 "$RC" "degraded exit"
assert_grep "running=3 waiting=1" "$OUT" "output includes requests evidence"
events_grep '"event":"degraded".*"requests_running":3,"requests_waiting":1' "event JSON requests fields"
events_grep 'running=3 waiting=1' "event detail requests evidence"
assert_grep "running=3 waiting=1" "$FIX/state/recovery.json" "state last_health_summary evidence"
metrics_calls="$(grep -c '/metrics' "$MCALLS" 2>/dev/null || true)"
if [[ "$metrics_calls" =~ ^[0-9]+$ ]] && (( metrics_calls >= 2 )); then
  pass "metrics auth retry issued ($metrics_calls calls)"
else
  fail "expected >=2 /metrics calls for auth retry, got $metrics_calls"
fi
assert_grep "Authorization:\[redacted\]" "$MCALLS" "metrics retried with in-process key header"
assert_not_grep "SECRET_METRICS_KEY_XYZ" "$OUT" "API key not in output"
assert_not_grep "SECRET_METRICS_KEY_XYZ" "$FIX/logs/recovery-events.jsonl" "API key not in events"
assert_not_grep "SECRET_METRICS_KEY_XYZ" "$FIX/state/recovery.json" "API key not in state"
assert_not_grep "SECRET_METRICS_KEY_XYZ" "$MCALLS" "API key not logged by mock"

CASE="metrics-unavailable-unhealthy"
reset_fixture
echo 500 >"$MSTATE/metrics.code"
run_ctl --timer
assert_eq 1 "$RC" "degraded exit"
assert_eq 1 "$(state_get consecutive_failures)" "failure counted without metrics"
assert_grep "metrics=http/500 running=? waiting=?" "$OUT" "metrics unavailable evidence"
assert_eq 0 "$(restart_count)" "no restart"
echo 200 >"$MSTATE/metrics.code"
run_ctl --timer
assert_eq 0 "$RC" "recovered exit"
assert_eq "HEALTHY" "$(state_get phase)" "recovered phase"

# --- disabled / masked unit (F7) ---------------------------------------------
CASE="unit-disabled"
reset_fixture
echo disabled >"$MSTATE/new.enabled"
echo false >"$MSTATE/rank0.running"
run_ctl --timer
assert_eq 0 "$RC" "disabled exit"
assert_eq 0 "$(restart_count)" "no restart when disabled"
assert_grep "unit dsv41-route-a.service is disabled" "$OUT" "disabled observe message"
assert_eq "DEGRADED" "$(state_get phase)" "disabled phase"
events_grep '"event":"unit_disabled"'
run_ctl --timer
assert_eq 0 "$RC" "second disabled run exit"
assert_eq 0 "$(restart_count)" "still no restart when disabled"

CASE="unit-masked"
reset_fixture
echo masked >"$MSTATE/new.enabled"
echo false >"$MSTATE/rank0.running"
run_ctl --timer
assert_eq 0 "$RC" "masked exit"
assert_eq 0 "$(restart_count)" "no restart when masked"
assert_grep "is masked" "$OUT" "masked observe message"

# --- corrupt state JSON (F7) --------------------------------------------------
CASE="corrupt-state-json"
reset_fixture
printf '{not valid json' >"$FIX/state/recovery.json"
run_ctl --timer
assert_eq 0 "$RC" "healthy after corrupt exit"
assert_eq "HEALTHY" "$(state_get phase)" "phase after corrupt reset"
assert_eq 0 "$(restart_count)" "no restart on corrupt healthy state"
events_grep '"event":"state_corrupt"'
if ls "$FIX/state"/recovery.json.corrupt.* >/dev/null 2>&1; then
  pass "corrupt state backed up"
else
  fail "corrupt state backup missing"
fi

# --- action timeout (F7) ------------------------------------------------------
CASE="action-timeout"
reset_fixture
echo false >"$MSTATE/rank0.running"
write_state_json <<'JSON'
{"phase":"DEGRADED","consecutive_failures":2,"consecutive_recovery_failures":0,
 "actions_last_hour":[],"last_action_ts":0,"auto_heal_mode":"enabled","observing":false}
JSON
MOCK_RESTART_SLEEP=30 RECOVERY_RESTART_TIMEOUT=1 run_ctl --timer
assert_eq 2 "$RC" "timeout action exit"
assert_eq 1 "$(restart_count)" "one restart attempted"
assert_grep "restart rc=124" "$OUT" "timeout rc=124 logged"
assert_grep "restart failed" "$OUT" "timeout failure logged"
assert_eq "COOLDOWN" "$(state_get phase)" "timeout phase COOLDOWN"
assert_eq 1 "$(state_get consecutive_recovery_failures)" "timeout recovery failures 1"
events_grep '"event":"action_failed"'
RECOVERY_RESTART_TIMEOUT=1 run_ctl --timer
assert_eq 1 "$RC" "cooldown after timeout exit"
assert_eq 1 "$(restart_count)" "no duplicate action after timeout"

# --- kill -9 mid-action fixture: lease expiry takeover (F5) ------------------
CASE="kill9-lease-expiry-takeover"
reset_fixture
echo false >"$MSTATE/rank0.running"
now="$(date +%s)"
cat >"$TMP/kill9-helper.sh" <<'HELPER'
#!/usr/bin/env bash
# Auxiliary process: writes an active restart lease for itself, then is SIGKILLed.
python3 - "$1" "$2" <<'PY'
import json
import os
import sys

path = sys.argv[1]
now = int(sys.argv[2])
doc = {
    "phase": "RECOVERING",
    "consecutive_failures": 2,
    "consecutive_recovery_failures": 0,
    "actions_last_hour": [now],
    "last_action_ts": now,
    "last_action_kind": "restart",
    "last_restart_epoch": now,
    "active_lease": {
        "owner": "controller",
        "pid": os.getpid(),
        "started_epoch": now,
        "expires_epoch": now + 60,
        "action": "restart",
    },
}
with open(path, "w", encoding="utf-8") as fh:
    json.dump(doc, fh, indent=2)
PY
kill -9 $$
HELPER
chmod +x "$TMP/kill9-helper.sh"
"$TMP/kill9-helper.sh" "$FIX/state/recovery.json" "$now"
helper_rc=$?
assert_eq 137 "$helper_rc" "helper died from SIGKILL"
run_ctl --timer
assert_eq 0 "$RC" "active lease skip exit"
assert_eq 0 "$(restart_count)" "no action while killed lease unexpired"
assert_grep "observe-only (active lease" "$OUT" "active lease observe"
events_grep '"event":"lease_active_skip"'
# Advance time past the killed owner's lease expiry (fixture edit, no 60s wait).
python3 - "$FIX/state/recovery.json" <<'PY'
import json
import sys
import time

path = sys.argv[1]
doc = json.load(open(path, encoding="utf-8"))
doc["active_lease"]["expires_epoch"] = int(time.time()) - 5
doc["active_lease"]["started_epoch"] = int(time.time()) - 70
json.dump(doc, open(path, "w", encoding="utf-8"), indent=2)
PY
# Next cycle reclaims the expired lease, but min restart interval avoids a duplicate action.
run_ctl --timer
assert_eq 1 "$RC" "reclaimed lease cooldown exit"
assert_eq 0 "$(restart_count)" "no duplicate action right after lease reclaim"
assert_grep "lease_reclaimed" "$FIX/logs/recovery-events.jsonl" "lease_reclaimed event"
assert_eq "COOLDOWN" "$(state_get phase)" "cooldown after reclaim"
# A later eligible cycle safely takes over and performs exactly one restart.
RECOVERY_MIN_RESTART_INTERVAL=0 MOCK_RESTART_HEALS=1 run_ctl --timer
assert_eq 0 "$RC" "takeover action exit"
assert_eq 1 "$(restart_count)" "exactly one takeover restart"
assert_eq "HEALTHY" "$(state_get phase)" "phase after takeover"
events_grep '"event":"action_success"'

# --- rollback failure -> NEEDS_OPERATOR (F7) ---------------------------------
CASE="rollback-failure-needs-operator"
reset_fixture
echo false >"$MSTATE/rank0.running"
write_state_json <<'JSON'
{"phase":"DEGRADED","consecutive_failures":3,"consecutive_recovery_failures":3,
 "actions_last_hour":[],"last_action_ts":0,"auto_heal_mode":"enabled","observing":false}
JSON
AUTO_ROLLBACK=1 MOCK_ROLLBACK_RC=1 MOCK_ROLLBACK_OK=0 RECOVERY_MAX_ACTIONS_PER_HOUR=10 run_ctl --timer
assert_eq 2 "$RC" "rollback failure exit"
assert_eq "NEEDS_OPERATOR" "$(state_get phase)" "rollback failure phase NEEDS_OPERATOR"
assert_grep "rollback failed" "$FIX/state/recovery.json" "rollback failure reason in state"
events_grep '"event":"action_failed"'
assert_grep '"event":"action_failed".*rollback failed' "$FIX/logs/recovery-events.jsonl" "rollback failure event detail"
rollbacks="$(grep -c "rollback.sh " "$MCALLS" 2>/dev/null || true)"
assert_eq 1 "$rollbacks" "rollback attempted once"
run_ctl --timer
assert_eq 2 "$RC" "sticky NEEDS_OPERATOR exit"
assert_eq 1 "$(grep -c "rollback.sh " "$MCALLS" 2>/dev/null || true)" "no second rollback after NEEDS_OPERATOR"

# --- rollback.sh -------------------------------------------------------------
RB="$TMP/rb"
build_rb() {
  rm -rf "$RB"
  mkdir -p "$RB/systemd" "$RB/state" "$RB/logs" "$RB/etc/dsv41-flash-uncensored.service.d" "$RB/etc"
  printf '[Service]\nEnvironment=SOCKET_IFNAME=enp1s0f0np0\n' >"$RB/systemd/dsv41-flash-uncensored.rollback-env.conf"
  printf '[Unit]\nDescription=old new unit fixture\n' >"$RB/etc/dsv41-route-a.service"
  printf 'old dropin content\n' >"$RB/etc/dsv41-flash-uncensored.service.d/zz-route-a-rollback.conf"
  cat >"$RB/stop.sh" <<'RB_STOP'
#!/usr/bin/env bash
printf 'stop.sh RECOVERY_LOCK_HELD=%s\n' "${RECOVERY_LOCK_HELD:-0}" >>"$RB_CALLS"
touch "$RB_STOP_MARKER"
exit 0
RB_STOP
  chmod +x "$RB/stop.sh"
  : >"$TMP/rb.calls"
  rm -f "$TMP/rb.stop.marker"
}
run_rb() {
  env PATH="$MOCK:$PATH" MOCK_STATE="$MSTATE" MOCK_CALLS="$MCALLS" \
    RB_CALLS="$TMP/rb.calls" RB_STOP_MARKER="$TMP/rb.stop.marker" \
    ROLLBACK_BASE="$RB" ROLLBACK_SYSTEMD_DIR="$RB/etc" \
    ROLLBACK_STATE_DIR="$RB/state" ROLLBACK_LOG_DIR="$RB/logs" \
    ROLLBACK_EVENTS_FILE="$RB/logs/recovery-events.jsonl" \
    ROLLBACK_LOCK_FILE="$RB/state/recovery.lock" \
    ROLLBACK_STATE_FILE="$RB/state/recovery.json" \
    MOCK_SYSTEMCTL_STOP_FAIL_TIMER="${MOCK_SYSTEMCTL_STOP_FAIL_TIMER:-}" \
    bash "$ROLLBACK" "$@" >"$OUT" 2>&1
  RC=$?
}

CASE="rollback-dry-run"
reset_fixture
build_rb
before="$(cd "$RB" && find . -type f -exec sha256sum {} + | LC_ALL=C sort)"
run_rb --dry-run
assert_eq 0 "$RC" "exit code"
assert_grep "ROLLBACK_DRY_RUN" "$OUT" "dry-run plan"
assert_grep "PASS: rollback dry-run plan printed" "$OUT" "dry-run PASS"
after="$(cd "$RB" && find . -type f -exec sha256sum {} + | LC_ALL=C sort)"
[[ "$before" == "$after" ]] && pass "dry-run wrote nothing" || fail "dry-run modified files"
[[ ! -e "$RB/state/recovery.lock" && ! -e "$RB/state/recovery.lock.d" ]] && pass "dry-run took no lock" || fail "dry-run created lock"
[[ ! -e "$RB/state/recovery.json" ]] && pass "dry-run wrote no recovery state" || fail "dry-run wrote recovery state"
assert_not_grep "systemctl" "$MCALLS" "dry-run called no systemctl"

CASE="rollback-real"
reset_fixture
build_rb
run_rb
assert_eq 0 "$RC" "exit code"
assert_grep "ROLLBACK_DONE" "$OUT" "ROLLBACK_DONE printed"
assert_grep "PASS: rolled back" "$OUT" "PASS line"
test -f "$TMP/rb.stop.marker" && pass "stop.sh called" || fail "stop.sh not called"
assert_grep "stop.sh RECOVERY_LOCK_HELD=1" "$TMP/rb.calls" "stop.sh called with lock-held env"
assert_grep "systemctl stop dsv41-route-a-recovery.timer" "$MCALLS" "recovery timer stopped before rollback"
assert_grep "systemctl disable dsv41-route-a-recovery.timer" "$MCALLS" "recovery timer disabled before rollback"
for extra_timer in dsv41-route-a-observer.timer dsv41-route-a-readiness.timer dsv41-route-a-drift.timer \
    dsv41-cost-sampler.timer dsv41-prompt-cache-history.timer dsv41-storage-inventory.timer; do
  assert_grep "systemctl stop $extra_timer" "$MCALLS" "timer $extra_timer stopped before rollback"
  assert_grep "systemctl disable $extra_timer" "$MCALLS" "timer $extra_timer disabled before rollback"
done
[[ ! -e "$RB/etc/dsv41-route-a.service" ]] && pass "new unit removed" || fail "new unit still present"
cmp -s "$RB/systemd/dsv41-flash-uncensored.rollback-env.conf" "$RB/etc/dsv41-flash-uncensored.service.d/zz-route-a-rollback.conf" && pass "drop-in installed" || fail "drop-in not installed"
[[ -f "$(ls "$RB"/state/rollback-backup/*/dsv41-route-a.service 2>/dev/null | head -n1)" ]] && pass "new unit backed up" || fail "new unit backup missing"
[[ -f "$(ls "$RB"/state/rollback-backup/*/zz-route-a-rollback.conf 2>/dev/null | head -n1)" ]] && pass "existing drop-in backed up" || fail "drop-in backup missing"
assert_grep "systemctl start dsv41-flash-uncensored.service" "$MCALLS" "old service started"
events_rb="$RB/logs/recovery-events.jsonl"
assert_grep '"event":"rollback_start"' "$events_rb" "rollback_start event"
assert_grep '"event":"rollback_done"' "$events_rb" "rollback_done event"
if python3 - "$RB/state/recovery.json" <<'PY'
import json
import sys
doc = json.load(open(sys.argv[1], encoding="utf-8"))
assert doc["phase"] == "ROLLED_BACK", doc.get("phase")
assert doc.get("active_lease") == {}, doc.get("active_lease")
assert int(doc.get("last_rollback_epoch", 0)) > 0, doc.get("last_rollback_epoch")
PY
then pass "rollback wrote state phase=ROLLED_BACK (lease cleared)"; else fail "rollback state wrong"; fi

CASE="rollback-failure-real"
reset_fixture
build_rb
MOCK_OLD_START_RC=1 run_rb
assert_eq 2 "$RC" "failed rollback exit"
assert_grep "FAIL: rollback failed" "$OUT" "failure output"
assert_grep "systemctl stop dsv41-route-a-recovery.timer" "$MCALLS" "timer stopped before failed rollback"
if python3 - "$RB/state/recovery.json" <<'PY'
import json
import sys
doc = json.load(open(sys.argv[1], encoding="utf-8"))
assert doc["phase"] == "NEEDS_OPERATOR", doc.get("phase")
assert "rollback failed" in doc.get("needs_operator_reason", ""), doc.get("needs_operator_reason")
PY
then pass "failed rollback wrote phase=NEEDS_OPERATOR + reason"; else fail "failed rollback state wrong"; fi
assert_grep '"event":"rollback_failed"' "$RB/logs/recovery-events.jsonl" "rollback_failed event"

CASE="rollback-timer-stop-fail"
reset_fixture
build_rb
MOCK_SYSTEMCTL_STOP_FAIL_TIMER="dsv41-route-a-observer.timer" run_rb
assert_eq 2 "$RC" "failed timer stop exit"
assert_grep '"event":"timer_stop_failed"' "$RB/logs/recovery-events.jsonl" "timer_stop_failed event"
assert_grep "could not stop timer dsv41-route-a-observer.timer" "$OUT" "failed timer named"
if python3 - "$RB/state/recovery.json" <<'PY'
import json, sys
doc = json.load(open(sys.argv[1], encoding="utf-8"))
assert doc.get("phase") == "NEEDS_OPERATOR", doc.get("phase")
assert "timer" in doc.get("needs_operator_reason", ""), doc.get("needs_operator_reason")
PY
then pass "rollback timer stop failure is fail-closed NEEDS_OPERATOR"; else fail "rollback timer fail state wrong"; fi
[[ ! -e "$TMP/rb.stop.marker" ]] && pass "stop.sh not called when timer stop fails" || fail "stop.sh called despite timer fail-closed"

CASE="rollback-controller-caller"
reset_fixture
build_rb
python3 - "$RB/state/recovery.json" <<'PY'
import json
import sys
import time
now = int(time.time())
json.dump({
    "phase": "ROLLBACKING",
    "active_lease": {"owner": "controller", "pid": 1, "started_epoch": now, "expires_epoch": now + 600, "action": "rollback"},
    "needs_operator_reason": "",
}, open(sys.argv[1], "w"))
PY
RECOVERY_LOCK_HELD=1 run_rb
assert_eq 0 "$RC" "caller with held lease allowed"
assert_grep "PASS: rolled back" "$OUT" "rollback succeeded for controller caller"
assert_not_grep "busy-skip" "$OUT" "controller caller not busy-skipped"
test -f "$TMP/rb.stop.marker" && pass "stop.sh called for controller caller" || fail "stop.sh not called"
if python3 - "$RB/state/recovery.json" <<'PY'
import json
import sys
doc = json.load(open(sys.argv[1], encoding="utf-8"))
assert doc["phase"] == "ROLLED_BACK", doc.get("phase")
assert doc.get("active_lease") == {}, doc.get("active_lease")
PY
then pass "controller-caller rollback wrote ROLLED_BACK and cleared lease"; else fail "controller-caller state wrong"; fi

CASE="rollback-lock-busy"
reset_fixture
build_rb
hold_lock_begin "$RB/state/recovery.lock"
run_rb
assert_eq 0 "$RC" "exit code"
assert_grep "busy-skip" "$OUT" "busy-skip"
[[ ! -e "$TMP/rb.stop.marker" ]] && pass "no stop.sh call" || fail "stop.sh invoked while locked"
assert_not_grep "systemctl stop" "$MCALLS" "no systemctl mutation"
assert_grep '"event":"rollback_busy_skip"' "$RB/logs/recovery-events.jsonl" "busy skip event"
hold_lock_end

CASE="rollback-lease-active"
reset_fixture
build_rb
python3 - "$RB/state/recovery.json" <<'PY'
import json, sys, time
json.dump({"phase": "RECOVERING", "active_lease": {"owner": "controller", "pid": 1, "started_epoch": int(time.time()), "expires_epoch": int(time.time()) + 600, "action": "restart"}}, open(sys.argv[1], "w"))
PY
run_rb
assert_eq 0 "$RC" "exit code"
assert_grep "busy-skip" "$OUT" "busy-skip on active lease"
[[ ! -e "$TMP/rb.stop.marker" ]] && pass "no stop.sh call during lease" || fail "stop.sh invoked during lease"
assert_grep '"event":"rollback_busy_skip"' "$RB/logs/recovery-events.jsonl" "lease busy skip event"

# --- route-a-status.sh -------------------------------------------------------
CASE="route-a-status"
reset_fixture
now="$(date +%s)"
write_state_json <<JSON
{"phase":"HEALTHY","consecutive_failures":0,"consecutive_recovery_failures":0,
 "last_failure_reason":"","last_failure_epoch":0,"actions_last_hour":[],
 "last_action_ts":0,"last_action_kind":"","maintenance_until":0,"next_action_epoch":0,"active_lease":{},
 "first_enabled_epoch":$(($now - 1000)),"observe_until_epoch":$(($now + 50000)),
 "auto_heal_mode":"observe","observing":true,
 "last_health_summary":"http=200 status=ok containers=4/4 metrics=http/200 running=2 waiting=0"}
JSON
printf '{"ts":"2026-12-24T21:00:00+08:00","source":"controller","event":"action_success","phase":"HEALTHY","detail":"restart succeeded","requests_running":2,"requests_waiting":0,"next_action_epoch":0}\n' >"$FIX/logs/recovery-events.jsonl"
printf '{"overall":"PASS","generated_at":"2026-12-24T04:30:00+08:00","counts":{"pass":12,"warn":0,"fail":0}}\n' >"$FIX/state/readiness-status.json"
env PATH="$MOCK:$PATH" STATUS_ROOT="$FIX" STATUS_STATE_DIR="$FIX/state" STATUS_LOG_DIR="$FIX/logs" \
  STATUS_STATE_FILE="$FIX/state/recovery.json" STATUS_EVENTS_FILE="$FIX/logs/recovery-events.jsonl" \
  STATUS_READINESS_FILE="$FIX/state/readiness-status.json" bash "$STATUS" >"$OUT" 2>&1
RC=$?
assert_eq 0 "$RC" "healthy status exit"
assert_grep "phase: HEALTHY" "$OUT" "phase shown"
assert_grep "action_success" "$OUT" "recent event shown"
assert_grep "next_action:" "$OUT" "next action shown"
assert_grep "readiness: PASS" "$OUT" "readiness shown"
assert_grep "auto_heal: mode=observe observing=true" "$OUT" "observe window shown"
assert_grep "remaining=" "$OUT" "observe remaining shown"
assert_grep "last_health: http=200 status=ok" "$OUT" "last health evidence shown"
assert_grep "running=2 waiting=0" "$OUT" "event requests evidence shown in status"
write_state_json <<JSON
{"phase":"NEEDS_OPERATOR","consecutive_failures":6,"consecutive_recovery_failures":3,
 "actions_last_hour":[],"next_action_epoch":0,"active_lease":{},"needs_operator_reason":"3 failed recoveries"}
JSON
env PATH="$MOCK:$PATH" STATUS_ROOT="$FIX" STATUS_STATE_DIR="$FIX/state" STATUS_LOG_DIR="$FIX/logs" \
  STATUS_STATE_FILE="$FIX/state/recovery.json" STATUS_EVENTS_FILE="$FIX/logs/recovery-events.jsonl" \
  STATUS_READINESS_FILE="$FIX/state/readiness-status.json" bash "$STATUS" >"$OUT" 2>&1
RC=$?
assert_eq 2 "$RC" "NEEDS_OPERATOR status exit"
assert_grep "FAIL: route-a recovery phase=NEEDS_OPERATOR" "$OUT" "FAIL status line"

# -----------------------------------------------------------------------------
if (( FAILURES == 0 )); then
  echo "PASS test-recovery-controller: all cases passed"
  exit 0
fi
echo "FAIL test-recovery-controller: $FAILURES assertion(s) failed" >&2
exit 1
