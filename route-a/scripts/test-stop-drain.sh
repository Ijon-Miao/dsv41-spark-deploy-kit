#!/usr/bin/env bash
# -----------------------------------------------------------------------------
# test-stop-drain.sh — offline self-test for stop.sh drain/stop safety.
#
# Uses PATH mocks for docker/ssh/curl (never touches live containers or the
# production state directory) and temporary fixtures created with mktemp.
# Covers: graceful drain success (waiting running+waiting+pending_saves+loads),
# pending_saves>0 / pending_loads>0 never stop, pending->0 drain completes,
# graceful_drain without pending metrics WARN fallback and strict fail-closed,
# drain timeout refuses to stop anything, legacy-engine fallback (WARN, no
# SIGUSR1), FORCE=1, docker stop failure / exit 137 / stuck container / worker
# stop failure leave the container in place, DRY_RUN, manual lock busy-skip,
# maintenance marker, and start.sh recovery.lock / active_lease rules.
# -----------------------------------------------------------------------------
set -uo pipefail

DEPLOY_DIR="$(cd -- "$(dirname -- "$(readlink -f "$0")")/.." && pwd -P)"
STOP="$DEPLOY_DIR/stop.sh"
START="$DEPLOY_DIR/start.sh"
TMP="$(mktemp -d "${TMPDIR:-/tmp}/test-stop-drain.XXXXXX")" || exit 1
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
STATE="$TMP/mockstate"
LOGS="$TMP/logs"
RUNDIR="$TMP/runstate"
mkdir -p "$MOCK" "$STATE" "$LOGS" "$RUNDIR"
CALLS="$STATE/docker.calls"
SSH_CALLS="$STATE/ssh.calls"
CURL_CALLS="$STATE/curl.calls"
FLOCK_CALLS="$STATE/flock.calls"
OUT="$TMP/output.log"

FAILURES=0
CASE=""

pass() { printf 'PASS %s: %s\n' "$CASE" "$1"; }
fail() {
  printf 'FAIL %s: %s\n' "$CASE" "$1" >&2
  FAILURES=$((FAILURES + 1))
}
assert_rc() {
  local expected="$1" actual="$2"
  [[ "$actual" == "$expected" ]] && pass "exit code $actual" || fail "exit code expected $expected, got $actual"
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
assert_file() {
  local path="$1" label="${2:-$1}"
  [[ -e "$path" ]] && pass "exists $label" || fail "missing $label: $path"
}
assert_not_file() {
  local path="$1" label="${2:-$1}"
  [[ ! -e "$path" ]] && pass "absent $label" || fail "unexpected $label: $path"
}

# python3 shim for Git Bash hosts where the Microsoft Store alias is not Python.
if ! python3 -c 'print(1)' >/dev/null 2>&1; then
  if command -v python >/dev/null 2>&1; then
    printf '#!/usr/bin/env bash\nexec python "$@"\n' >"$MOCK/python3"
    chmod +x "$MOCK/python3"
  fi
fi

cat >"$MOCK/docker" <<'MOCK_DOCKER'
#!/usr/bin/env bash
printf 'docker %s\n' "$*" >>"$MOCK_CALLS"
cmd="${1:-}"
shift || true
case "$cmd" in
  ps)
    printf '%s\n' "${MOCK_CONTAINER_NAME:-dsv41-route-a-tf}"
    exit 0
    ;;
  inspect)
    fmt=""
    while [[ $# -gt 0 ]]; do
      case "$1" in
        -f) fmt="$2"; shift 2 ;;
        *) shift ;;
      esac
    done
    case "$fmt" in
      *State.Status*) cat "$MOCK_STATE/local.state" 2>/dev/null || echo "running true 0" ;;
      *State.Running*) cat "$MOCK_STATE/local.running" 2>/dev/null || echo true ;;
      *Config.Env*) cat "$MOCK_STATE/local.env" 2>/dev/null || true ;;
      *) echo "unknown inspect format" ;;
    esac
    exit 0
    ;;
  kill)
    printf 'kill %s\n' "$*" >>"$MOCK_STATE/kill.calls"
    exit "${MOCK_DOCKER_KILL_RC:-0}"
    ;;
  stop)
    if [[ "${MOCK_DOCKER_STOP_RC:-0}" != "0" ]]; then
      exit "${MOCK_DOCKER_STOP_RC}"
    fi
    if [[ "${MOCK_DOCKER_STOP_STUCK:-0}" == "1" ]]; then
      echo "running true 0" >"$MOCK_STATE/local.state"
    else
      echo "exited false ${MOCK_DOCKER_STOP_EXIT:-0}" >"$MOCK_STATE/local.state"
      echo "false" >"$MOCK_STATE/local.running"
    fi
    exit 0
    ;;
  rm)
    exit "${MOCK_DOCKER_RM_RC:-0}"
    ;;
  logs)
    echo "fake rank0 log line"
    exit 0
    ;;
  *)
    exit 0
    ;;
esac
MOCK_DOCKER

cat >"$MOCK/ssh" <<'MOCK_SSH'
#!/usr/bin/env bash
printf 'ssh %s\n' "$*" >>"$MOCK_SSH_CALLS"
if [[ "${MOCK_SSH_UNREACHABLE:-0}" == "1" ]]; then
  exit 255
fi
host=""
cmd=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    -o) shift 2 ;;
    -o*) shift ;;
    root@*|*@*) host="$1"; shift; cmd="$*"; break ;;
    *) shift ;;
  esac
done
case "$cmd" in
  true|"true 2>/dev/null")
    exit 0
    ;;
  *"docker ps -a"*)
    if [[ "${MOCK_WORKER_CONTAINER_MISSING:-0}" == "1" ]]; then
      exit 0
    fi
    printf '%s\n' "${MOCK_CONTAINER_NAME:-dsv41-route-a-tf}"
    exit 0
    ;;
  *"docker stop"*)
    if [[ "${MOCK_SSH_STOP_RC:-0}" != "0" ]]; then
      exit "${MOCK_SSH_STOP_RC}"
    fi
    echo "exited false ${MOCK_SSH_STOP_EXIT:-0}" >"$MOCK_STATE/worker.state"
    exit 0
    ;;
  *"docker inspect"*)
    cat "$MOCK_STATE/worker.state" 2>/dev/null || echo "running true 0"
    exit 0
    ;;
  *"docker rm"*)
    exit "${MOCK_SSH_RM_RC:-0}"
    ;;
  *save_log*)
    echo "/root/route-a-1214/logs/fake-rank.log.gz"
    exit 0
    ;;
  *)
    exit 0
    ;;
esac
MOCK_SSH

cat >"$MOCK/curl" <<'MOCK_CURL'
#!/usr/bin/env bash
printf 'curl %s\n' "$*" >>"$MOCK_CURLS"
with_code=0
url=""
for arg in "$@"; do
  case "$arg" in
    -w) with_code=1 ;;
    http://*) url="$arg" ;;
  esac
done
body=""
code="200"
case "$url" in
  */v1/capabilities)
    code="$(cat "$MOCK_STATE/capabilities.code" 2>/dev/null || echo 404)"
    body="$(cat "$MOCK_STATE/capabilities.body" 2>/dev/null || echo '{}')"
    ;;
  */health)
    code="$(cat "$MOCK_STATE/health.code" 2>/dev/null || echo 200)"
    body="$(cat "$MOCK_STATE/health.body" 2>/dev/null || echo '{"status":"ok"}')"
    ;;
  */metrics)
    mode="$(cat "$MOCK_STATE/metrics.mode" 2>/dev/null || echo zero)"
    count=0
    [[ -f "$MOCK_STATE/metrics.count" ]] && count="$(cat "$MOCK_STATE/metrics.count")"
    count=$((count + 1))
    echo "$count" >"$MOCK_STATE/metrics.count"
    case "$mode" in
      busy)
        body=$'tensorfold:requests_running 2\ntensorfold:requests_waiting 0\ntensorfold:prompt_disk_pending_saves 0\ntensorfold:prompt_disk_pending_loads 0\n'
        ;;
      busy_then_zero)
        if (( count <= 1 )); then
          body=$'tensorfold:requests_running 2\ntensorfold:requests_waiting 1\ntensorfold:prompt_disk_pending_saves 0\ntensorfold:prompt_disk_pending_loads 0\n'
        else
          body=$'tensorfold:requests_running 0\ntensorfold:requests_waiting 0\ntensorfold:prompt_disk_pending_saves 0\ntensorfold:prompt_disk_pending_loads 0\n'
        fi
        ;;
      pending_saves)
        body=$'tensorfold:requests_running 0\ntensorfold:requests_waiting 0\ntensorfold:prompt_disk_pending_saves 2\ntensorfold:prompt_disk_pending_loads 0\n'
        ;;
      pending_loads)
        body=$'tensorfold:requests_running 0\ntensorfold:requests_waiting 0\ntensorfold:prompt_disk_pending_saves 0\ntensorfold:prompt_disk_pending_loads 3\n'
        ;;
      pending_then_zero)
        if (( count <= 2 )); then
          body=$'tensorfold:requests_running 0\ntensorfold:requests_waiting 0\ntensorfold:prompt_disk_pending_saves 1\ntensorfold:prompt_disk_pending_loads 1\n'
        else
          body=$'tensorfold:requests_running 0\ntensorfold:requests_waiting 0\ntensorfold:prompt_disk_pending_saves 0\ntensorfold:prompt_disk_pending_loads 0\n'
        fi
        ;;
      no_pending)
        body=$'tensorfold:requests_running 0\ntensorfold:requests_waiting 0\n'
        ;;
      *)
        body=$'tensorfold:requests_running 0\ntensorfold:requests_waiting 0\ntensorfold:prompt_disk_pending_saves 0\ntensorfold:prompt_disk_pending_loads 0\n'
        ;;
    esac
    ;;
  *)
    body="{}"
    ;;
esac
if (( with_code )); then
  printf '%s\n%s\n' "$body" "$code"
else
  printf '%s\n' "$body"
fi
exit 0
MOCK_CURL
cat >"$MOCK/flock" <<'MOCK_FLOCK'
#!/usr/bin/env bash
# Mock flock for Git Bash hosts without flock(1); tests can force a busy lock on a fd.
printf 'flock %s\n' "$*" >>"$MOCK_FLOCK_CALLS"
fd="${2:-}"
if [[ -n "${MOCK_FLOCK_FAIL_FD:-}" && "$fd" == "$MOCK_FLOCK_FAIL_FD" ]]; then
  exit 1
fi
exit 0
MOCK_FLOCK
chmod +x "$MOCK/docker" "$MOCK/ssh" "$MOCK/curl" "$MOCK/flock"
# Use the python3 shim (when needed) for this test script's own fixture helpers too.
export PATH="$MOCK:$PATH"

# Fixture defaults reset before each scenario.
reset_state() {
  mkdir -p "$STATE" "$LOGS" "$RUNDIR"
  : >"$CALLS"
  : >"$SSH_CALLS"
  : >"$CURL_CALLS"
  : >"$FLOCK_CALLS"
  : >"$STATE/kill.calls"
  echo true >"$STATE/local.running"
  echo "running true 0" >"$STATE/local.state"
  echo "running true 0" >"$STATE/worker.state"
  rm -f "$STATE/metrics.count"
  echo zero >"$STATE/metrics.mode"
  echo 404 >"$STATE/capabilities.code"
  echo '{}' >"$STATE/capabilities.body"
  echo 200 >"$STATE/health.code"
  echo '{"status":"ok"}' >"$STATE/health.body"
  rm -f "$RUNDIR/maintenance.until"
  rm -rf "$RUNDIR/recovery.lock.d" "$RUNDIR/recovery.lock"
  rm -f "$LOGS"/*.gz
  printf 'SECRETKEY123\n' >"$TMP/api-key"
  chmod 600 "$TMP/api-key"
  : >"$OUT"
}

# Run stop.sh with the mock PATH and fixtures. Sets RC.
run_stop() {
  env -u INVOCATION_ID \
    PATH="$MOCK:$PATH" \
    MOCK_STATE="$STATE" MOCK_CALLS="$CALLS" MOCK_SSH_CALLS="$SSH_CALLS" MOCK_CURLS="$CURL_CALLS" \
    MOCK_FLOCK_CALLS="$FLOCK_CALLS" \
    WORKER="root@worker1.test" WORKER2="root@worker2.test" WORKER3="root@worker3.test" \
    CONTAINER_NAME="dsv41-route-a-tf" \
    LOG_DIR="$LOGS" STATE_DIR="$RUNDIR" LOG_KEEP=3 \
    HOST="127.0.0.1" PORT="18888" STOP_API_KEY_FILE="$TMP/api-key" \
    DRAIN_POLL_INTERVAL="${DRAIN_POLL_INTERVAL_OVERRIDE:-0}" \
    DRAIN_TIMEOUT="${DRAIN_TIMEOUT_OVERRIDE:-10}" \
    STOP_TIMEOUT="${STOP_TIMEOUT_OVERRIDE:-5}" \
    DRAIN_FALLBACK_STABLE_SECONDS="${DRAIN_FALLBACK_SECONDS_OVERRIDE:-0}" \
    DRAIN_STABLE_READS=2 \
    STOP_SHUTDOWN_MODE="${STOP_SHUTDOWN_MODE_OVERRIDE:-0}" \
    "$@" \
    bash "$STOP" >"$OUT" 2>&1
  RC=$?
}

# Start.sh lock/lease fixture: START_LOCK_CHECK_ONLY=1 exits right after the
# shared recovery.lock + active_lease validation (no container/docker work).
run_start() {
  local -a invocation=(-u INVOCATION_ID)
  if [[ -n "${INVOCATION_ID:-}" ]]; then
    invocation=(INVOCATION_ID="$INVOCATION_ID")
  fi
  env "${invocation[@]}" \
    PATH="$MOCK:$PATH" \
    MOCK_STATE="$STATE" MOCK_CALLS="$CALLS" MOCK_SSH_CALLS="$SSH_CALLS" MOCK_CURLS="$CURL_CALLS" \
    MOCK_FLOCK_CALLS="$FLOCK_CALLS" \
    WORKER="root@worker1.test" WORKER2="root@worker2.test" WORKER3="root@worker3.test" \
    CONTAINER_NAME="dsv41-route-a-tf" \
    STATE_DIR="$TMP/startstate" LOG_DIR="$TMP/startlogs" \
    ENGINE_BIN_DIR="$TMP/engine" PROMPT_DISK_HOST_DIR="$TMP/kvcache" \
    PROMPT_DISK_DIR="/var/lib/tensorfold/kvcache" ENGRAM_HOST_DIR="$TMP/engram" \
    PROMPT_DISK_GIB=200 PROMPT_DISK_TAG="route-a-test" \
    START_LOCK_CHECK_ONLY=1 \
    "$@" \
    bash "$START" >"$OUT" 2>&1
  RC=$?
}

reset_start_state() {
  rm -rf "$TMP/startstate" "$TMP/startlogs"
  mkdir -p "$TMP/startstate" "$TMP/startlogs"
  : >"$FLOCK_CALLS"
  : >"$CALLS"
  : >"$SSH_CALLS"
  : >"$CURL_CALLS"
  : >"$OUT"
}

# Write a recovery.json fixture with an active lease for start.sh tests.
write_start_lease() {
  local action="$1" expires="$2"
  python3 - "$TMP/startstate/recovery.json" "$action" "$expires" <<'PY'
import json
import sys
json.dump({
    "phase": "RECOVERING" if sys.argv[2] == "restart" else "ROLLBACKING",
    "active_lease": {
        "owner": "controller",
        "pid": 4242,
        "started_epoch": int(sys.argv[3]) - 60,
        "expires_epoch": int(sys.argv[3]),
        "action": sys.argv[2],
    },
}, open(sys.argv[1], "w"), indent=2)
PY
}

# Count lines matching a pattern in a file (0 when absent).
count_grep() {
  local pattern="$1" file="$2"
  grep -c -- "$pattern" "$file" 2>/dev/null || true
}

# --- 1. graceful drain success ------------------------------------------------
CASE="graceful-success"
reset_state
echo 200 >"$STATE/capabilities.code"
echo '{"lifecycle":{"graceful_drain":true}}' >"$STATE/capabilities.body"
echo '{"status":"draining"}' >"$STATE/health.body"
echo busy_then_zero >"$STATE/metrics.mode"
run_stop
assert_rc 0 "$RC"
assert_grep "kill -s SIGUSR1 dsv41-route-a-tf" "$CALLS" "SIGUSR1 sent to local rank 0"
assert_not_grep "SIGUSR1" "$SSH_CALLS" "SIGUSR1 never sent to workers"
assert_grep "docker stop -t 5 dsv41-route-a-tf" "$CALLS" "local docker stop with STOP_TIMEOUT"
assert_grep "docker rm -f dsv41-route-a-tf" "$CALLS" "local docker rm after exited"
assert_grep "PASS: stopped and removed" "$OUT" "PASS summary"
assert_grep "Drain complete" "$OUT" "drain completion logged"
assert_grep "pending_metrics=reported" "$OUT" "pending metrics reported"
assert_grep "prompt_disk_pending_saves=0 prompt_disk_pending_loads=0" "$OUT" "pending counters zero logged"
[[ "$(count_grep "docker rm -f 'dsv41-route-a-tf'" "$SSH_CALLS")" == "3" ]] && pass "3 worker rm calls" || fail "expected 3 worker rm calls"
[[ "$(ls "$LOGS"/*-rank0.log.gz 2>/dev/null | wc -l)" -ge 1 ]] && pass "rank0 log saved" || fail "rank0 log not saved"
assert_grep "^[0-9][0-9]*$" "$RUNDIR/maintenance.until" "manual maintenance marker written"
assert_not_file "$RUNDIR/recovery.lock.d" "manual lock released"
assert_not_grep "SECRETKEY123" "$OUT" "API key not printed"
assert_grep "docker inspect -f {{.State.Status}}" "$CALLS" "exit state inspected before rm"
stop_line="$(grep -n "docker stop -t 5 dsv41-route-a-tf" "$CALLS" | head -n1 | cut -d: -f1)"
rm_line="$(grep -n "docker rm -f dsv41-route-a-tf" "$CALLS" | head -n1 | cut -d: -f1)"
if [[ -n "$stop_line" && -n "$rm_line" ]] && (( stop_line < rm_line )); then pass "stop precedes rm"; else fail "stop/rm order wrong"; fi

# --- 2. drain timeout refuses to stop anything --------------------------------
CASE="drain-timeout"
reset_state
echo 200 >"$STATE/capabilities.code"
echo '{"lifecycle":{"graceful_drain":true}}' >"$STATE/capabilities.body"
echo '{"status":"draining"}' >"$STATE/health.body"
echo busy >"$STATE/metrics.mode"
DRAIN_TIMEOUT_OVERRIDE=0 run_stop
assert_rc 1 "$RC"
assert_not_grep "docker stop" "$CALLS" "no local docker stop on timeout"
assert_not_grep "docker rm" "$CALLS" "no local docker rm on timeout"
assert_not_grep "docker stop" "$SSH_CALLS" "no worker docker stop on timeout"
assert_not_grep "docker rm" "$SSH_CALLS" "no worker docker rm on timeout"
assert_grep "FORCE=1" "$OUT" "FORCE=1 hint printed"
assert_grep "FAIL: drain timed out" "$OUT" "drain timeout failure logged"
assert_grep "kill -s SIGUSR1 dsv41-route-a-tf" "$CALLS" "SIGUSR1 sent before timeout"
assert_not_file "$RUNDIR/maintenance.until" "no maintenance marker on timeout"
assert_not_file "$RUNDIR/recovery.lock.d" "manual lock released after timeout"

# --- 3. capabilities advertises graceful_drain but /health never draining ------
CASE="drain-never-draining"
reset_state
echo 200 >"$STATE/capabilities.code"
echo '{"lifecycle":{"graceful_drain":true}}' >"$STATE/capabilities.body"
echo '{"status":"ok"}' >"$STATE/health.body"
echo zero >"$STATE/metrics.mode"
DRAIN_TIMEOUT_OVERRIDE=0 run_stop
assert_rc 1 "$RC"
assert_not_grep "docker stop" "$CALLS" "no stop when status never draining"
assert_not_grep "docker stop" "$SSH_CALLS" "no worker stop when status never draining"

# --- 3b. pending_saves > 0 blocks stop until timeout --------------------------
CASE="pending-saves-blocks-stop"
reset_state
echo 200 >"$STATE/capabilities.code"
echo '{"lifecycle":{"graceful_drain":true}}' >"$STATE/capabilities.body"
echo '{"status":"draining"}' >"$STATE/health.body"
echo pending_saves >"$STATE/metrics.mode"
DRAIN_TIMEOUT_OVERRIDE=0 run_stop
assert_rc 1 "$RC"
assert_not_grep "docker stop" "$CALLS" "no local stop while pending_saves>0"
assert_not_grep "docker stop" "$SSH_CALLS" "no worker stop while pending_saves>0"
assert_grep "prompt_disk_pending_saves=2" "$OUT" "pending_saves shown in timeout"
assert_grep "FAIL: drain timed out" "$OUT" "pending_saves timeout logged"

# --- 3c. pending_loads > 0 blocks stop until timeout --------------------------
CASE="pending-loads-blocks-stop"
reset_state
echo 200 >"$STATE/capabilities.code"
echo '{"lifecycle":{"graceful_drain":true}}' >"$STATE/capabilities.body"
echo '{"status":"draining"}' >"$STATE/health.body"
echo pending_loads >"$STATE/metrics.mode"
DRAIN_TIMEOUT_OVERRIDE=0 run_stop
assert_rc 1 "$RC"
assert_not_grep "docker stop" "$CALLS" "no local stop while pending_loads>0"
assert_not_grep "docker stop" "$SSH_CALLS" "no worker stop while pending_loads>0"
assert_grep "prompt_disk_pending_loads=3" "$OUT" "pending_loads shown in timeout"
assert_grep "FAIL: drain timed out" "$OUT" "pending_loads timeout logged"

# --- 3d. pending > 0 then zero: drain completes only after zero ---------------
CASE="pending-until-zero"
reset_state
echo 200 >"$STATE/capabilities.code"
echo '{"lifecycle":{"graceful_drain":true}}' >"$STATE/capabilities.body"
echo '{"status":"draining"}' >"$STATE/health.body"
echo pending_then_zero >"$STATE/metrics.mode"
run_stop
assert_rc 0 "$RC"
assert_grep "Drain complete" "$OUT" "drain completion after pending zero"
assert_grep "prompt_disk_pending_saves=0 prompt_disk_pending_loads=0" "$OUT" "completion records zero pending"
assert_grep "pending_metrics=reported" "$OUT" "reported pending metrics"
assert_grep "docker stop -t 5 dsv41-route-a-tf" "$CALLS" "stop after pending zero"
metrics_reads="$(cat "$STATE/metrics.count" 2>/dev/null || echo 0)"
if (( metrics_reads >= 4 )); then pass "polled until pending zero ($metrics_reads reads)"; else fail "expected >=4 metrics reads, got $metrics_reads"; fi

# --- 3e. graceful_drain without pending metrics: WARN + fallback --------------
CASE="missing-pending-metrics-warn"
reset_state
echo 200 >"$STATE/capabilities.code"
echo '{"lifecycle":{"graceful_drain":true}}' >"$STATE/capabilities.body"
echo '{"status":"draining"}' >"$STATE/health.body"
echo no_pending >"$STATE/metrics.mode"
run_stop
assert_rc 0 "$RC"
assert_grep "WARN: graceful_drain=true but /metrics lacks tensorfold:prompt_disk_pending_saves/prompt_disk_pending_loads" "$OUT" "missing pending metrics warned"
assert_grep "DRAIN_WARN pending_metrics_missing; fallback=running+waiting" "$OUT" "missing pending fallback recorded"
assert_grep "pending_metrics=missing" "$OUT" "completion records missing pending"
assert_grep "docker stop -t 5 dsv41-route-a-tf" "$CALLS" "stop after fallback"

# --- 3f. graceful_drain without pending metrics + strict: fail closed ---------
CASE="missing-pending-metrics-strict"
reset_state
echo 200 >"$STATE/capabilities.code"
echo '{"lifecycle":{"graceful_drain":true}}' >"$STATE/capabilities.body"
echo '{"status":"draining"}' >"$STATE/health.body"
echo no_pending >"$STATE/metrics.mode"
DRAIN_REQUIRE_PENDING_METRICS=1 run_stop
assert_rc 1 "$RC"
assert_not_grep "docker stop" "$CALLS" "no local stop when strict and pending metrics missing"
assert_not_grep "docker stop" "$SSH_CALLS" "no worker stop when strict and pending metrics missing"
assert_grep "FAIL: graceful_drain=true but /metrics lacks" "$OUT" "strict missing pending failure"
assert_grep "DRAIN_REQUIRE_PENDING_METRICS=1" "$OUT" "strict hint reported"

# --- 4. legacy engine fallback: WARN and no SIGUSR1 ---------------------------
CASE="legacy-fallback"
reset_state
echo 404 >"$STATE/capabilities.code"
echo '{"status":"ok"}' >"$STATE/health.body"
echo busy_then_zero >"$STATE/metrics.mode"
run_stop
assert_rc 0 "$RC"
assert_grep "WARN: engine does not advertise lifecycle.graceful_drain=true" "$OUT" "legacy fallback warned"
assert_not_grep "kill -s SIGUSR1" "$CALLS" "no SIGUSR1 on legacy engine"
[[ ! -s "$STATE/kill.calls" ]] && pass "no local kill recorded at all" || fail "unexpected local kill recorded"
assert_grep "docker stop -t 5 dsv41-route-a-tf" "$CALLS" "legacy stop performed"
assert_grep "docker rm -f dsv41-route-a-tf" "$CALLS" "legacy rm performed"

# --- 5. FORCE=1 skips drain ---------------------------------------------------
CASE="force-skip-drain"
reset_state
echo 200 >"$STATE/capabilities.code"
echo '{"lifecycle":{"graceful_drain":true}}' >"$STATE/capabilities.body"
echo '{"status":"draining"}' >"$STATE/health.body"
echo busy >"$STATE/metrics.mode"
FORCE=1 run_stop
assert_rc 0 "$RC"
assert_grep "WARN: FORCE=1: skipping drain" "$OUT" "FORCE warning printed"
assert_not_grep "/v1/capabilities" "$CURL_CALLS" "capabilities not checked under FORCE"
assert_not_grep "kill -s SIGUSR1" "$CALLS" "no SIGUSR1 under FORCE"
assert_grep "docker stop -t 5 dsv41-route-a-tf" "$CALLS" "stop performed under FORCE"
assert_grep "docker rm -f dsv41-route-a-tf" "$CALLS" "rm performed under FORCE"

# --- 6. docker stop failure must not remove the container ---------------------
CASE="docker-stop-failure"
reset_state
FORCE=1 MOCK_DOCKER_STOP_RC=1 run_stop
assert_rc 1 "$RC"
assert_not_grep "docker rm" "$CALLS" "no local rm after docker stop failure"
assert_grep "docker stop failed for rank 0" "$OUT" "docker stop failure warned"
assert_grep "FAIL: dsv41-route-a-tf was not stopped" "$OUT" "FAIL summary printed"

# --- 7. container still running after stop is not removed ---------------------
CASE="container-stuck"
reset_state
FORCE=1 MOCK_DOCKER_STOP_STUCK=1 run_stop
assert_rc 1 "$RC"
assert_not_grep "docker rm" "$CALLS" "no local rm when container still running"
assert_grep "did not reach exited" "$OUT" "stuck container warned"

# --- 8. worker docker stop failure must not remove worker container -----------
CASE="worker-stop-failure"
reset_state
FORCE=1 MOCK_SSH_STOP_RC=1 run_stop
assert_rc 1 "$RC"
assert_not_grep "docker rm -f 'dsv41-route-a-tf'" "$SSH_CALLS" "no worker rm after worker stop failure"
assert_grep "docker stop failed for rank 1" "$OUT" "worker stop failure warned"
assert_grep "FAIL: dsv41-route-a-tf was not stopped" "$OUT" "FAIL summary printed"

# --- 8b. non-zero exit code 137 (SIGKILL) must fail and not remove container ---
CASE="sigkill-exit137"
reset_state
FORCE=1 MOCK_DOCKER_STOP_EXIT=137 run_stop
assert_rc 1 "$RC"
assert_not_grep "docker rm" "$CALLS" "no local rm after exit 137"
assert_grep "code 137" "$OUT" "exit 137 failure reported"

# --- 8c. any other non-zero exit code (e.g. 143) must also fail without rm ------
CASE="nonzero-exit143"
reset_state
FORCE=1 MOCK_DOCKER_STOP_EXIT=143 run_stop
assert_rc 1 "$RC"
assert_not_grep "docker rm" "$CALLS" "no local rm after exit 143"
assert_grep "code 143" "$OUT" "exit 143 failure reported"

# --- 8d. worker exit 137 (SIGKILL) is accepted, logged and the worker container removed
CASE="worker-sigkill-137"
reset_state
FORCE=1 MOCK_SSH_STOP_EXIT=137 run_stop
assert_rc 0 "$RC"
assert_grep "docker rm -f 'dsv41-route-a-tf'" "$SSH_CALLS" "worker rm after exit 137"
assert_grep "code 137 (SIGKILL)" "$OUT" "worker 137 accepted warning"
assert_grep "PASS: stopped and removed dsv41-route-a-tf" "$OUT" "stop overall PASS after worker 137"

# --- 9. DRY_RUN changes nothing ------------------------------------------------
CASE="dry-run"
reset_state
DRY_RUN=1 run_stop
assert_rc 0 "$RC"
assert_not_grep "kill " "$STATE/kill.calls" "no kill in dry-run"
assert_not_grep "docker stop" "$CALLS" "no local stop in dry-run"
assert_not_grep "docker rm" "$CALLS" "no local rm in dry-run"
assert_not_grep "docker stop" "$SSH_CALLS" "no worker stop in dry-run"
assert_not_grep "docker rm" "$SSH_CALLS" "no worker rm in dry-run"
assert_grep "DRY_RUN=1" "$OUT" "dry-run plan printed"
assert_grep "no SIGUSR1 to workers" "$OUT" "dry-run explains worker signal policy"
assert_not_file "$RUNDIR/maintenance.until" "dry-run writes no maintenance marker"

# --- 10. manual lock busy-skip -------------------------------------------------
CASE="manual-lock-busy"
reset_state
# stop.sh uses flock(1) (mock here): force fd 9 busy; also keep the mkdir fallback marker.
mkdir -p "$RUNDIR/recovery.lock.d"
MOCK_FLOCK_FAIL_FD=9 FORCE=1 run_stop
assert_rc 0 "$RC"
assert_grep "busy-skip" "$OUT" "busy-skip reported"
assert_not_grep "docker stop" "$CALLS" "no stop while lock held"
assert_not_grep "docker rm" "$CALLS" "no rm while lock held"
assert_not_grep "docker stop" "$SSH_CALLS" "no worker stop while lock held"
assert_grep "flock -n 9" "$FLOCK_CALLS" "manual stop attempted recovery.lock"
rmdir "$RUNDIR/recovery.lock.d"

# --- 11. start.sh shared recovery.lock + active_lease (F4) -------------------
CASE="start-lock-ok"
reset_start_state
run_start
assert_rc 0 "$RC"
assert_grep "PASS: start lock probe ok" "$OUT" "start lock probe PASS"
assert_grep "flock -n 8" "$FLOCK_CALLS" "start.lock acquired"
assert_grep "flock -n 7" "$FLOCK_CALLS" "recovery.lock acquired"

CASE="start-lock-busy"
reset_start_state
MOCK_FLOCK_FAIL_FD=7 run_start
assert_rc 1 "$RC"
assert_grep "recovery action in progress: state/recovery.lock is held" "$OUT" "busy recovery.lock fails loudly"
assert_not_grep "PASS: start lock probe ok" "$OUT" "no start probe PASS when lock busy"

CASE="start-lease-manual-rejected"
reset_start_state
write_start_lease restart "$(($(date +%s) + 600))"
run_start
assert_rc 1 "$RC"
assert_grep "active lease owner=controller action=restart" "$OUT" "manual start sees active lease"
assert_grep "manual start is refused" "$OUT" "manual start refused hint"
assert_not_grep "PASS: start lock probe ok" "$OUT" "no start probe PASS while lease active"

CASE="start-lease-restart-allowed"
reset_start_state
write_start_lease restart "$(($(date +%s) + 600))"
INVOCATION_ID="fixture-invocation" run_start
assert_rc 0 "$RC"
assert_grep "INVOCATION_ID is set: continuing start" "$OUT" "controller restart lease allowed with INVOCATION_ID"
assert_grep "PASS: start lock probe ok" "$OUT" "start probe PASS under controller restart"

CASE="start-lease-rollback-rejected"
reset_start_state
write_start_lease rollback "$(($(date +%s) + 600))"
INVOCATION_ID="fixture-invocation" run_start
assert_rc 1 "$RC"
assert_grep "active lease owner=controller action=rollback" "$OUT" "rollback lease shown"
assert_not_grep "PASS: start lock probe ok" "$OUT" "rollback lease never allowed"

CASE="start-lease-expired-allowed"
reset_start_state
write_start_lease rollback "$(($(date +%s) - 10))"
run_start
assert_rc 0 "$RC"
assert_grep "PASS: start lock probe ok" "$OUT" "expired lease ignored"

CASE="start-corrupt-state-allowed"
reset_start_state
printf '{broken json' >"$TMP/startstate/recovery.json"
run_start
assert_rc 0 "$RC"
assert_grep "state/recovery.json is corrupt; proceeding" "$OUT" "corrupt state warned"
assert_grep "PASS: start lock probe ok" "$OUT" "corrupt state proceeds"

CASE="shutdown-worker-unreachable-warn"
reset_state
STOP_SHUTDOWN_MODE_OVERRIDE=1 MOCK_SSH_UNREACHABLE=1 FORCE=1 run_stop
assert_rc 0 "$RC"
assert_grep "shutdown/reboot in progress" "$OUT" "shutdown WARN reported"
assert_grep "unknown_workers=3" "$OUT" "unreachable workers counted"
assert_grep "PASS\|WARN: shutdown/reboot" "$OUT" "degraded WARN summary"

CASE="manual-worker-unreachable-fail"
reset_state
MOCK_SSH_UNREACHABLE=1 FORCE=1 run_stop
assert_rc 1 "$RC"
assert_grep "FAIL: dsv41-route-a-tf was not stopped/removed on every Spark" "$OUT" "manual stop remains fail-closed"

# --- summary -------------------------------------------------------------------
if (( FAILURES == 0 )); then
  echo "PASS test-stop-drain: all cases passed"
  exit 0
fi
echo "FAIL test-stop-drain: $FAILURES assertion(s) failed" >&2
exit 1
