#!/usr/bin/env bash
# -----------------------------------------------------------------------------
# recovery-controller.sh — single-writer recovery state machine with a global
# circuit breaker for the route-a stack.
#
# One writer only: dsv41-route-a-recovery.timer (30s) and
# dsv41-route-a-failure.service (OnFailure) both call this script; rollback.sh
# and manual stops share state/recovery.lock. Lock busy => append a busy-skip
# event and exit 0 (no queuing storm).
#
# Phases: HEALTHY, DEGRADED, RECOVERING, ROLLBACKING, ROLLED_BACK, COOLDOWN,
# NEEDS_OPERATOR. State is persisted atomically in state/recovery.json
# (previous copy state/recovery.json.bak). Fields: consecutive_failures,
# consecutive_recovery_failures, actions_last_hour[], last_action_ts,
# last_heartbeat_epoch/last_heartbeat_at (refreshed on every timer run),
# maintenance_until, active_lease{...}, next_action_epoch,
# first_enabled_epoch, observe_until_epoch, auto_heal_mode, observing, ...
#
# Policy:
#   * Healthy = all 4 rank containers Running AND rank0 /health 200 status=ok
#     AND /metrics requests_running/requests_waiting readable (metrics are
#     fetched in-process; a Bearer key from /run/dsv41-flash/api-key is used
#     only if /metrics challenges and is never printed). status=draining is
#     observe-only (intentional drain).
#   * 3 consecutive unhealthy checks (FAILURE_THRESHOLD) are required before an
#     action. Actions: systemctl restart dsv41-route-a.service with timeout and
#     post-action verification.
#   * Global breaker: at most 3 recovery actions per rolling hour
#     (MAX_ACTIONS_PER_HOUR) and at least 600s between restarts
#     (MIN_RESTART_INTERVAL). The active lease is released while the action
#     runs so other entries observe rather than block; a crashed owner's lease
#     is safely reclaimed after it expires.
#   * 3 consecutive failed recovery actions -> NEEDS_OPERATOR (sticky until
#     operator --reset; no action).
#   * AUTO_HEAL default = observe window: first_enabled_epoch is recorded on
#     first run and observe_until_epoch = first_enabled_epoch + 86400s
#     (RECOVERY_OBSERVE_SECONDS); before expiry failures are recorded/observed
#     without restart. AUTO_HEAL=1 explicitly overrides (immediate actions);
#     AUTO_HEAL=0 disables actions permanently (observe-only).
#   * NEEDS_OPERATOR is sticky: old stack active still wins as ROLLED_BACK, but
#     otherwise no automatic action until --reset.
#   * AUTO_ROLLBACK=0 by default; when non-zero, an extreme failure after
#     MAX_RECOVERY_FAILURES restart failures delegates to rollback.sh with
#     RECOVERY_LOCK_HELD=1 (shared lock contract).
#   * Old stack active (dsv41-flash-uncensored.service=active) => ROLLED_BACK,
#     observe only (never restarts the new stack over a rollback).
#   * maintenance_until / state/maintenance.until > now => observe only.
#
# Modes: --timer (default), --on-failure (records event/state only, never
# acts), --reset (operator reset), --help.
# Exit codes: 0 PASS/observe, 1 WARN (degraded/cooldown), 2 FAIL (action failed
# or NEEDS_OPERATOR).
# -----------------------------------------------------------------------------
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "$(readlink -f "${BASH_SOURCE[0]}")")" && pwd -P)"
ROOT="${RECOVERY_ROOT:-$(cd -- "$SCRIPT_DIR/.." && pwd -P)}"
STATE_DIR="${RECOVERY_STATE_DIR:-$ROOT/state}"
LOG_DIR="${RECOVERY_LOG_DIR:-$ROOT/logs}"
STATE_FILE="${RECOVERY_STATE_FILE:-$STATE_DIR/recovery.json}"
LOCK_FILE="${RECOVERY_LOCK_FILE:-$STATE_DIR/recovery.lock}"
EVENTS_FILE="${RECOVERY_EVENTS_FILE:-$LOG_DIR/recovery-events.jsonl}"
MAINTENANCE_FILE="${RECOVERY_MAINTENANCE_FILE:-$STATE_DIR/maintenance.until}"
CONTAINER_NAME="${RECOVERY_CONTAINER_NAME:-dsv41-route-a-tf}"
SERVICE="${RECOVERY_SERVICE:-dsv41-route-a.service}"
OLD_SERVICE="${RECOVERY_OLD_SERVICE:-dsv41-flash-uncensored.service}"
API_HOST="127.0.0.1"
PORT="${RECOVERY_PORT:-8888}"
API_KEY_FILE="${RECOVERY_API_KEY_FILE:-/run/dsv41-flash/api-key}"
AUTO_HEAL="${AUTO_HEAL:-observe}"
AUTO_ROLLBACK="${AUTO_ROLLBACK:-0}"
OBSERVE_SECONDS="${RECOVERY_OBSERVE_SECONDS:-86400}"
FAILURE_THRESHOLD="${RECOVERY_FAILURE_THRESHOLD:-3}"
MAX_RECOVERY_FAILURES="${RECOVERY_MAX_RECOVERY_FAILURES:-3}"
MAX_ACTIONS_PER_HOUR="${RECOVERY_MAX_ACTIONS_PER_HOUR:-3}"
MIN_RESTART_INTERVAL="${RECOVERY_MIN_RESTART_INTERVAL:-600}"
RESTART_TIMEOUT="${RECOVERY_RESTART_TIMEOUT:-1500}"
ROLLBACK_TIMEOUT="${RECOVERY_ROLLBACK_TIMEOUT:-1200}"
LEASE_GRACE="${RECOVERY_LEASE_GRACE:-120}"
CHECK_TIMEOUT="${RECOVERY_CHECK_TIMEOUT:-5}"
SSH_TIMEOUT="${RECOVERY_SSH_TIMEOUT:-5}"

case "$AUTO_HEAL" in
  observe) AUTO_HEAL_MODE="observe" ;;
  1) AUTO_HEAL_MODE="enabled" ;;
  0) AUTO_HEAL_MODE="disabled" ;;
  *) echo "FAIL: AUTO_HEAL must be 0, 1 or observe, not $AUTO_HEAL" >&2; exit 2 ;;
esac
[[ "$AUTO_ROLLBACK" =~ ^[0-9]+$ ]] || { echo "FAIL: AUTO_ROLLBACK must be a non-negative integer, not $AUTO_ROLLBACK" >&2; exit 2; }
for pair in "RECOVERY_FAILURE_THRESHOLD:$FAILURE_THRESHOLD" "RECOVERY_MAX_RECOVERY_FAILURES:$MAX_RECOVERY_FAILURES" \
  "RECOVERY_MAX_ACTIONS_PER_HOUR:$MAX_ACTIONS_PER_HOUR" "RECOVERY_MIN_RESTART_INTERVAL:$MIN_RESTART_INTERVAL" \
  "RECOVERY_RESTART_TIMEOUT:$RESTART_TIMEOUT" "RECOVERY_ROLLBACK_TIMEOUT:$ROLLBACK_TIMEOUT" \
  "RECOVERY_LEASE_GRACE:$LEASE_GRACE" "RECOVERY_CHECK_TIMEOUT:$CHECK_TIMEOUT" "RECOVERY_SSH_TIMEOUT:$SSH_TIMEOUT" \
  "RECOVERY_OBSERVE_SECONDS:$OBSERVE_SECONDS"; do
  name="${pair%%:*}"
  value="${pair#*:}"
  [[ "$value" =~ ^[0-9]+$ ]] || { echo "FAIL: $name must be a non-negative integer, not $value" >&2; exit 2; }
done
(( FAILURE_THRESHOLD >= 1 && MAX_RECOVERY_FAILURES >= 1 && MAX_ACTIONS_PER_HOUR >= 1 )) || {
  echo "FAIL: thresholds must be positive" >&2
  exit 2
}

MODE="timer"
MODE_SOURCE="controller"
LOCK_KIND=""
LOCK_FD_OPEN=""
LEASE_CLEARED=0
WORKER_HOSTS=()
HEALTH_OK=0
DRAINING=0
HEALTH_HTTP="000"
HEALTH_STATUS="unreachable"
METRICS_OK=0
METRICS_HTTP="000"
REQ_RUNNING="?"
REQ_WAITING="?"
CONTAINERS_RUNNING=0
CONTAINERS_DOWN=""
HEALTH_SUMMARY=""
ACTIVE_STATE=""
SUB_STATE=""
UNIT_JOB=""
META_CHANGED=0

# Defaults for state fields (loaded by state_load).
S_PHASE="UNKNOWN"
S_CONSECUTIVE_FAILURES=0
S_CONSECUTIVE_RECOVERY_FAILURES=0
S_LAST_FAILURE_REASON=""
S_LAST_FAILURE_EPOCH=0
S_ACTIONS_LAST_HOUR=""
S_LAST_ACTION_TS=0
S_LAST_ACTION_KIND=""
S_LAST_RESTART_EPOCH=0
S_LAST_ROLLBACK_EPOCH=0
S_LAST_SUCCESS_EPOCH=0
S_LAST_HEARTBEAT_EPOCH=0
S_LAST_HEARTBEAT_AT=""
S_MAINTENANCE_UNTIL=0
S_NEXT_ACTION_EPOCH=0
S_NEEDS_OPERATOR_REASON=""
S_ONFAILURE_EVENTS=0
S_LAST_HEALTH_SUMMARY=""
S_LEASE_OWNER=""
S_LEASE_PID=0
S_LEASE_STARTED=0
S_LEASE_EXPIRES=0
S_LEASE_ACTION=""
S_STATE_EXISTS=0
S_STATE_CORRUPT=0
S_FIRST_ENABLED_EPOCH=0
S_OBSERVE_UNTIL_EPOCH=0
S_AUTO_HEAL_MODE=""
S_OBSERVING=0

# Print usage from the header comment block.
usage() {
  awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0"
}

# True when a command exists.
have() {
  command -v "$1" >/dev/null 2>&1
}

# Collapse whitespace/newlines and trim a detail string to one line.
one_line() {
  local value="${1-}"

  value="$(printf '%s' "$value" | tr '\r\n\t' '   ' | tr -s ' ')"
  value="${value# }"
  value="${value% }"
  if (( ${#value} > 400 )); then
    value="${value:0:397}..."
  fi
  printf '%s' "$value"
}

# Escape a string for a one-line JSON field.
json_escape() {
  local value="${1-}"

  value="${value//\\/\\\\}"
  value="${value//\"/\\\"}"
  printf '%s' "$value" | tr -d '\r\n\t'
}

# Append one audit event to logs/recovery-events.jsonl + logger.
# Args: $1 — source; $2 — event; $3 — detail.
record_event() {
  local source="${1:?source required}"
  local event="${2:?event required}"
  local detail
  local line
  local req_running_json="null" req_waiting_json="null"

  detail="$(one_line "${3:-}")"
  [[ "${REQ_RUNNING:-}" =~ ^[0-9]+$ ]] && req_running_json="${REQ_RUNNING}"
  [[ "${REQ_WAITING:-}" =~ ^[0-9]+$ ]] && req_waiting_json="${REQ_WAITING}"
  mkdir -p "$LOG_DIR" 2>/dev/null || true
  line="$(printf '{"ts":"%s","epoch":%s,"source":"%s","event":"%s","phase":"%s","consecutive_failures":%s,"consecutive_recovery_failures":%s,"action":"%s","detail":"%s","requests_running":%s,"requests_waiting":%s,"metrics_http":"%s","next_action_epoch":%s,"pid":%s}' \
    "$(date -Is)" "$(date +%s)" "$(json_escape "$source")" "$(json_escape "$event")" \
    "$(json_escape "${S_PHASE:-UNKNOWN}")" "${S_CONSECUTIVE_FAILURES:-0}" "${S_CONSECUTIVE_RECOVERY_FAILURES:-0}" \
    "$(json_escape "${S_LAST_ACTION_KIND:-}")" "$(json_escape "$detail")" \
    "$req_running_json" "$req_waiting_json" "$(json_escape "${METRICS_HTTP:-000}")" \
    "${S_NEXT_ACTION_EPOCH:-0}" "$$")"
  printf '%s\n' "$line" >>"$EVENTS_FILE" 2>/dev/null || echo "WARN: could not append event to $EVENTS_FILE" >&2
  if have logger; then
    logger -t dsv41-recovery -- "$event: $detail" 2>/dev/null || true
  fi
  return 0
}

# Take state/recovery.lock non-blocking (or retry a few times).
# Args: $1 — attempts (default 1); $2 — delay seconds (default 0.2).
acquire_lock() {
  local attempts="${1:-1}"
  local delay="${2:-0.2}"
  local attempt

  mkdir -p "$STATE_DIR" 2>/dev/null || return 1
  for (( attempt = 0; attempt < attempts; attempt++ )); do
    if have flock; then
      if [[ -z "$LOCK_FD_OPEN" ]]; then
        exec 9>>"$LOCK_FILE"
        LOCK_FD_OPEN=1
      fi
      if flock -n 9; then
        LOCK_KIND="flock"
        return 0
      fi
    else
      # Portable fallback for hosts without flock(1) (e.g. Git Bash test hosts).
      if mkdir "$LOCK_FILE.d" 2>/dev/null; then
        LOCK_KIND="mkdir"
        return 0
      fi
    fi
    if (( attempt + 1 < attempts )); then
      sleep "$delay"
    fi
  done
  if [[ -n "$LOCK_FD_OPEN" ]]; then
    exec 9>&-
    LOCK_FD_OPEN=""
  fi
  return 1
}

# Release state/recovery.lock if held.
release_lock() {
  case "$LOCK_KIND" in
    flock)
      if [[ -n "$LOCK_FD_OPEN" ]]; then
        exec 9>&-
        LOCK_FD_OPEN=""
      fi
      ;;
    mkdir)
      rmdir "$LOCK_FILE.d" 2>/dev/null || true
      ;;
  esac
  LOCK_KIND=""
}

# Cleanup trap: always release the lock we hold.
cleanup_on_exit() {
  local rc=$?

  release_lock
  return "$rc"
}

# Resolve worker SSH targets from env or route-a scripts/local.sh (no config.sh dependency).
# Args: $1 — file; $2 — variable name.
parse_shell_assignment() {
  local file="${1:?file required}"
  local key="${2:?key required}"
  local line

  [[ -r "$file" ]] || return 0
  line="$(grep -E "^[[:space:]]*${key}=" "$file" 2>/dev/null | tail -n1 || true)"
  [[ -n "$line" ]] || return 0
  line="${line#*=}"
  line="${line%%#*}"
  line="$(printf '%s' "$line" | tr -d "\"' \t")"
  printf '%s\n' "$line"
}

resolve_workers() {
  local local_file="$ROOT/scripts/local.sh"
  local index key value

  WORKER_HOSTS=()
  for index in 1 2 3; do
    key="WORKER"
    (( index == 1 )) || key="WORKER${index}"
    value="${!key:-}"
    if [[ -z "$value" ]]; then
      value="$(parse_shell_assignment "$local_file" "$key")"
    fi
    if [[ -n "$value" ]]; then
      WORKER_HOSTS+=("$value")
    fi
  done
}

# Load state/recovery.json into S_* variables (defaults when missing/corrupt).
state_load() {
  local output=""

  if ! output="$(STATE_FILE="$STATE_FILE" python3 - <<'PY'
import json
import os
import shlex

path = os.environ["STATE_FILE"]
exists = os.path.isfile(path)
corrupt = False
data = {}
if exists:
    try:
        with open(path, encoding="utf-8") as fh:
            loaded = json.load(fh)
        if isinstance(loaded, dict):
            data = loaded
        else:
            corrupt = True
    except Exception:
        corrupt = True


def get(key, default):
    value = data.get(key, default)
    return default if value is None else value


def ival(value, default=0):
    try:
        return int(value)
    except Exception:
        return default


lease = get("active_lease", {})
if not isinstance(lease, dict):
    lease = {}
acts = get("actions_last_hour", [])
if not isinstance(acts, list):
    acts = []
acts_int = []
for item in acts:
    try:
        acts_int.append(int(item))
    except Exception:
        pass
values = {
    "S_PHASE": str(get("phase", "HEALTHY")),
    "S_CONSECUTIVE_FAILURES": ival(get("consecutive_failures", 0)),
    "S_CONSECUTIVE_RECOVERY_FAILURES": ival(get("consecutive_recovery_failures", 0)),
    "S_LAST_FAILURE_REASON": str(get("last_failure_reason", "")),
    "S_LAST_FAILURE_EPOCH": ival(get("last_failure_epoch", 0)),
    "S_ACTIONS_LAST_HOUR": " ".join(str(x) for x in acts_int),
    "S_LAST_ACTION_TS": ival(get("last_action_ts", 0)),
    "S_LAST_ACTION_KIND": str(get("last_action_kind", "")),
    "S_LAST_RESTART_EPOCH": ival(get("last_restart_epoch", 0)),
    "S_LAST_ROLLBACK_EPOCH": ival(get("last_rollback_epoch", 0)),
    "S_LAST_SUCCESS_EPOCH": ival(get("last_success_epoch", 0)),
    "S_MAINTENANCE_UNTIL": ival(get("maintenance_until", 0)),
    "S_NEXT_ACTION_EPOCH": ival(get("next_action_epoch", 0)),
    "S_NEEDS_OPERATOR_REASON": str(get("needs_operator_reason", "")),
    "S_ONFAILURE_EVENTS": ival(get("onfailure_events", 0)),
    "S_LAST_HEALTH_SUMMARY": str(get("last_health_summary", "")),
    "S_LEASE_OWNER": str(lease.get("owner", "") or ""),
    "S_LEASE_PID": ival(lease.get("pid", 0)),
    "S_LEASE_STARTED": ival(lease.get("started_epoch", 0)),
    "S_LEASE_EXPIRES": ival(lease.get("expires_epoch", 0)),
    "S_LEASE_ACTION": str(lease.get("action", "") or ""),
    "S_LAST_HEARTBEAT_EPOCH": ival(get("last_heartbeat_epoch", 0)),
    "S_LAST_HEARTBEAT_AT": str(get("last_heartbeat_at", "") or ""),
    "S_STATE_EXISTS": "1" if exists else "0",
    "S_STATE_CORRUPT": "1" if corrupt else "0",
    "S_FIRST_ENABLED_EPOCH": ival(get("first_enabled_epoch", 0)),
    "S_OBSERVE_UNTIL_EPOCH": ival(get("observe_until_epoch", 0)),
    "S_AUTO_HEAL_MODE": str(get("auto_heal_mode", "")),
    "S_OBSERVING": "1" if bool(get("observing", False)) else "0",
}
for key, value in values.items():
    print(key + "=" + shlex.quote(str(value)))
PY
)"; then
    echo "FAIL: could not parse state $STATE_FILE" >&2
    return 1
  fi
  eval "$output"
  return 0
}

# Persist S_* variables atomically to state/recovery.json (backup .bak first).
state_save() {
  local tmp=""
  local rc=0

  mkdir -p "$STATE_DIR" 2>/dev/null || return 1
  tmp="$(mktemp "$STATE_DIR/.recovery.json.XXXXXX" 2>/dev/null)" || return 1
  if [[ -f "$STATE_FILE" ]]; then
    cp -p "$STATE_FILE" "$STATE_FILE.bak" 2>/dev/null || warn_state_backup
  fi
  S_PHASE="$S_PHASE" S_CONSECUTIVE_FAILURES="$S_CONSECUTIVE_FAILURES" \
    S_CONSECUTIVE_RECOVERY_FAILURES="$S_CONSECUTIVE_RECOVERY_FAILURES" \
    S_LAST_FAILURE_REASON="$S_LAST_FAILURE_REASON" S_LAST_FAILURE_EPOCH="$S_LAST_FAILURE_EPOCH" \
    S_ACTIONS_LAST_HOUR="$S_ACTIONS_LAST_HOUR" S_LAST_ACTION_TS="$S_LAST_ACTION_TS" \
    S_LAST_ACTION_KIND="$S_LAST_ACTION_KIND" S_LAST_RESTART_EPOCH="$S_LAST_RESTART_EPOCH" \
    S_LAST_ROLLBACK_EPOCH="$S_LAST_ROLLBACK_EPOCH" S_LAST_SUCCESS_EPOCH="$S_LAST_SUCCESS_EPOCH" \
    S_MAINTENANCE_UNTIL="$S_MAINTENANCE_UNTIL" S_NEXT_ACTION_EPOCH="$S_NEXT_ACTION_EPOCH" \
    S_NEEDS_OPERATOR_REASON="$S_NEEDS_OPERATOR_REASON" S_ONFAILURE_EVENTS="$S_ONFAILURE_EVENTS" \
    S_LAST_HEALTH_SUMMARY="$S_LAST_HEALTH_SUMMARY" S_LEASE_OWNER="$S_LEASE_OWNER" \
    S_LEASE_PID="$S_LEASE_PID" S_LEASE_STARTED="$S_LEASE_STARTED" S_LEASE_EXPIRES="$S_LEASE_EXPIRES" \
    S_LEASE_ACTION="$S_LEASE_ACTION" S_FIRST_ENABLED_EPOCH="$S_FIRST_ENABLED_EPOCH" \
    S_OBSERVE_UNTIL_EPOCH="$S_OBSERVE_UNTIL_EPOCH" S_AUTO_HEAL_MODE="$S_AUTO_HEAL_MODE" \
    S_OBSERVING="$S_OBSERVING" S_LAST_HEARTBEAT_EPOCH="$S_LAST_HEARTBEAT_EPOCH" \
    S_LAST_HEARTBEAT_AT="$S_LAST_HEARTBEAT_AT" \
    python3 - "$tmp" "$(date -Is)" "$(date +%s)" <<'PY' || rc=$?
import json
import os
import sys


def env(key, default=""):
    return os.environ.get(key, default)


def ival(key, default=0):
    try:
        return int(os.environ.get(key, str(default)))
    except Exception:
        return default


now_epoch = int(sys.argv[3])
actions = []
for token in env("S_ACTIONS_LAST_HOUR").split():
    try:
        ts = int(token)
    except Exception:
        continue
    # Uniformly prune actions_last_hour on every save (keeps only the rolling hour).
    if now_epoch - ts < 3600:
        actions.append(ts)
owner = env("S_LEASE_OWNER")
lease = {}
if owner:
    lease = {
        "owner": owner,
        "pid": ival("S_LEASE_PID"),
        "started_epoch": ival("S_LEASE_STARTED"),
        "expires_epoch": ival("S_LEASE_EXPIRES"),
        "action": env("S_LEASE_ACTION"),
    }
doc = {
    "schema": 1,
    "phase": env("S_PHASE", "UNKNOWN"),
    "updated_at": sys.argv[2],
    "updated_epoch": now_epoch,
    "last_heartbeat_epoch": ival("S_LAST_HEARTBEAT_EPOCH"),
    "last_heartbeat_at": env("S_LAST_HEARTBEAT_AT"),
    "consecutive_failures": ival("S_CONSECUTIVE_FAILURES"),
    "consecutive_recovery_failures": ival("S_CONSECUTIVE_RECOVERY_FAILURES"),
    "last_failure_reason": env("S_LAST_FAILURE_REASON"),
    "last_failure_epoch": ival("S_LAST_FAILURE_EPOCH"),
    "actions_last_hour": actions,
    "last_action_ts": ival("S_LAST_ACTION_TS"),
    "last_action_kind": env("S_LAST_ACTION_KIND"),
    "last_restart_epoch": ival("S_LAST_RESTART_EPOCH"),
    "last_rollback_epoch": ival("S_LAST_ROLLBACK_EPOCH"),
    "last_success_epoch": ival("S_LAST_SUCCESS_EPOCH"),
    "maintenance_until": ival("S_MAINTENANCE_UNTIL"),
    "next_action_epoch": ival("S_NEXT_ACTION_EPOCH"),
    "active_lease": lease,
    "needs_operator_reason": env("S_NEEDS_OPERATOR_REASON"),
    "onfailure_events": ival("S_ONFAILURE_EVENTS"),
    "last_health_summary": env("S_LAST_HEALTH_SUMMARY"),
    "first_enabled_epoch": ival("S_FIRST_ENABLED_EPOCH"),
    "observe_until_epoch": ival("S_OBSERVE_UNTIL_EPOCH"),
    "auto_heal_mode": env("S_AUTO_HEAL_MODE"),
    "observing": bool(ival("S_OBSERVING")),
}
with open(sys.argv[1], "w", encoding="utf-8") as fh:
    json.dump(doc, fh, ensure_ascii=False, indent=2)
    fh.write("\n")
PY
  if (( rc != 0 )); then
    rm -f "$tmp" 2>/dev/null || true
    echo "FAIL: could not write state $STATE_FILE" >&2
    return 1
  fi
  chmod 0644 "$tmp" 2>/dev/null || true
  if ! mv -f "$tmp" "$STATE_FILE"; then
    rm -f "$tmp" 2>/dev/null || true
    echo "FAIL: could not replace state $STATE_FILE" >&2
    return 1
  fi
  return 0
}

warn_state_backup() {
  echo "WARN: could not back up $STATE_FILE to $STATE_FILE.bak" >&2
  return 0
}

# Clear the active lease fields in memory.
clear_lease() {
  S_LEASE_OWNER=""
  S_LEASE_PID=0
  S_LEASE_STARTED=0
  S_LEASE_EXPIRES=0
  S_LEASE_ACTION=""
}

# Record/refresh the AUTO_HEAL observation window fields.
# first_enabled_epoch is set once; observe_until_epoch = first_enabled + OBSERVE_SECONDS.
# Sets META_CHANGED=1 when any field changed so the caller can save immediately.
# Args: $1 — current epoch.
ensure_observe_fields() {
  local now="${1:?epoch required}"
  local observing=0

  META_CHANGED=0
  if (( S_FIRST_ENABLED_EPOCH <= 0 )); then
    S_FIRST_ENABLED_EPOCH="$now"
    S_OBSERVE_UNTIL_EPOCH=$(( now + OBSERVE_SECONDS ))
    META_CHANGED=1
  fi
  if (( S_OBSERVE_UNTIL_EPOCH <= 0 )); then
    S_OBSERVE_UNTIL_EPOCH=$(( S_FIRST_ENABLED_EPOCH + OBSERVE_SECONDS ))
    META_CHANGED=1
  fi
  if [[ "$AUTO_HEAL_MODE" == "observe" ]] && (( now < S_OBSERVE_UNTIL_EPOCH )); then
    observing=1
  fi
  if [[ "$S_AUTO_HEAL_MODE" != "$AUTO_HEAL_MODE" ]]; then
    S_AUTO_HEAL_MODE="$AUTO_HEAL_MODE"
    META_CHANGED=1
  fi
  if [[ "$S_OBSERVING" != "$observing" ]]; then
    S_OBSERVING="$observing"
    META_CHANGED=1
  fi
  return 0
}

# Keep only action timestamps within the rolling hour.
prune_actions() {
  local now="${1:?epoch required}"
  local kept=""
  local ts

  for ts in $S_ACTIONS_LAST_HOUR; do
    [[ "$ts" =~ ^[0-9]+$ ]] || continue
    if (( now - ts < 3600 )); then
      kept="${kept:+$kept }$ts"
    fi
  done
  S_ACTIONS_LAST_HOUR="$kept"
}

# Run a command on a worker over ssh with a bounded timeout.
# Args: $1 — host; $2.. — command.
worker_ssh() {
  local host="${1:?host required}"

  shift
  if have timeout; then
    timeout $((SSH_TIMEOUT + 3)) ssh -o BatchMode=yes -o ConnectTimeout="$SSH_TIMEOUT" \
      -o ServerAliveInterval=5 -o ServerAliveCountMax=1 "$host" "$@" 2>/dev/null
  else
    ssh -o BatchMode=yes -o ConnectTimeout="$SSH_TIMEOUT" \
      -o ServerAliveInterval=5 -o ServerAliveCountMax=1 "$host" "$@" 2>/dev/null
  fi
}

# Fetch /metrics requests_running/requests_waiting as audit evidence (F6).
# If /metrics challenges (401/403), read the API key from API_KEY_FILE in-process
# (never printed/logged) and retry once. Sets METRICS_OK, METRICS_HTTP,
# REQ_RUNNING, REQ_WAITING ("?" when unavailable).
read_metrics_evidence() {
  local url="http://$API_HOST:$PORT/metrics"
  local response="" code="000" body="" key="" parsed=""
  local -a auth_args=()

  METRICS_OK=0
  METRICS_HTTP="000"
  REQ_RUNNING="?"
  REQ_WAITING="?"
  if ! response="$(curl -s --max-time "$CHECK_TIMEOUT" -w '\n%{http_code}' "$url" 2>/dev/null)"; then
    return 0
  fi
  code="${response##*$'\n'}"
  body="${response%$'\n'*}"
  if [[ "$code" == "401" || "$code" == "403" ]]; then
    if [[ -r "$API_KEY_FILE" ]]; then
      key="$(cat -- "$API_KEY_FILE" 2>/dev/null || true)"
    fi
    if [[ -n "$key" ]]; then
      auth_args=(-H "Authorization: Bearer $key")
      if response="$(curl -s --max-time "$CHECK_TIMEOUT" -w '\n%{http_code}' "${auth_args[@]}" "$url" 2>/dev/null)"; then
        code="${response##*$'\n'}"
        body="${response%$'\n'*}"
      else
        code="000"
        body=""
      fi
    fi
    key=""
  fi
  METRICS_HTTP="${code:-000}"
  [[ "$METRICS_HTTP" == "200" ]] || return 0
  parsed="$(printf '%s\n' "$body" | awk '
    $1 == "tensorfold:requests_running" || $1 == "requests_running" ||
      $1 == "tensorfold:num_requests_running" || $1 == "num_requests_running" { running = $2 }
    $1 == "tensorfold:requests_waiting" || $1 == "requests_waiting" ||
      $1 == "tensorfold:num_requests_waiting" || $1 == "num_requests_waiting" { waiting = $2 }
    END {
      if (running !~ /^[0-9]+$/ || waiting !~ /^[0-9]+$/) exit 1
      printf "%s %s\n", running, waiting
    }' 2>/dev/null)" || parsed=""
  if [[ "$parsed" =~ ^[0-9]+[[:space:]]+[0-9]+$ ]]; then
    read -r REQ_RUNNING REQ_WAITING <<<"$parsed"
    METRICS_OK=1
  fi
  return 0
}

# Check all 4 containers, rank0 /health and /metrics evidence.
# Sets HEALTH_OK, DRAINING, *_SUMMARY and requests_running/requests_waiting.
collect_health() {
  local rank0 value index=0 host resp body
  local -a down=()

  HEALTH_OK=0
  DRAINING=0
  HEALTH_HTTP="000"
  HEALTH_STATUS="unreachable"
  METRICS_OK=0
  METRICS_HTTP="000"
  REQ_RUNNING="?"
  REQ_WAITING="?"
  CONTAINERS_RUNNING=0
  down=()

  rank0="$(docker inspect -f '{{.State.Running}}' "$CONTAINER_NAME" 2>/dev/null || true)"
  if [[ "$rank0" == "true" ]]; then
    CONTAINERS_RUNNING=$((CONTAINERS_RUNNING + 1))
  else
    down+=("rank0(${rank0:-missing})")
  fi
  for host in "${WORKER_HOSTS[@]}"; do
    index=$((index + 1))
    value="$(worker_ssh "$host" "docker inspect -f '{{.State.Running}}' '$CONTAINER_NAME'" || true)"
    if [[ "$value" == "true" ]]; then
      CONTAINERS_RUNNING=$((CONTAINERS_RUNNING + 1))
    else
      down+=("rank$index(${value:-missing})")
    fi
  done
  CONTAINERS_DOWN="${down[*]:-}"

  if resp="$(curl -s --max-time "$CHECK_TIMEOUT" -w '\n%{http_code}' "http://$API_HOST:$PORT/health" 2>/dev/null)"; then
    HEALTH_HTTP="${resp##*$'\n'}"
    body="${resp%$'\n'*}"
    if [[ "$HEALTH_HTTP" == "200" ]]; then
      HEALTH_STATUS="$(printf '%s\n' "$body" | sed -n 's/.*"status"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' | head -n1)"
      [[ -n "$HEALTH_STATUS" ]] || HEALTH_STATUS="unknown"
    else
      HEALTH_STATUS="http_${HEALTH_HTTP}"
    fi
  else
    HEALTH_HTTP="000"
    HEALTH_STATUS="unreachable"
  fi
  read_metrics_evidence
  HEALTH_SUMMARY="http=$HEALTH_HTTP status=$HEALTH_STATUS containers=${CONTAINERS_RUNNING}/4${CONTAINERS_DOWN:+ down=$CONTAINERS_DOWN} metrics=http/${METRICS_HTTP} running=${REQ_RUNNING} waiting=${REQ_WAITING}"
  if (( ${#WORKER_HOSTS[@]} != 3 )); then
    HEALTH_SUMMARY+=" workers_configured=${#WORKER_HOSTS[@]}"
    return 0
  fi
  if [[ -z "$CONTAINERS_DOWN" && "$HEALTH_HTTP" == "200" && "$HEALTH_STATUS" == "ok" && "$METRICS_OK" == "1" ]]; then
    HEALTH_OK=1
  fi
  if [[ -z "$CONTAINERS_DOWN" && "$HEALTH_HTTP" == "200" && "$HEALTH_STATUS" == "draining" ]]; then
    DRAINING=1
  fi
  return 0
}

# Current state of the old service ("active" when the old stack is running).
read_old_active() {
  local value=""

  if have systemctl; then
    value="$(systemctl is-active "$OLD_SERVICE" 2>/dev/null || true)"
  fi
  printf '%s\n' "${value:-unknown}"
}

# UnitFileState of the new service (enabled/disabled/masked/...).
read_unit_enabled() {
  local value=""

  if have systemctl; then
    value="$(systemctl is-enabled "$SERVICE" 2>/dev/null || true)"
  fi
  printf '%s\n' "${value:-unknown}"
}

# ActiveState/SubState/Job of the new service.
read_unit_show() {
  local output="" key value

  ACTIVE_STATE=""
  SUB_STATE=""
  UNIT_JOB=""
  if ! have systemctl; then
    return 0
  fi
  output="$(systemctl show -p ActiveState -p SubState -p Job "$SERVICE" 2>/dev/null || true)"
  while IFS='=' read -r key value; do
    case "$key" in
      ActiveState) ACTIVE_STATE="$value" ;;
      SubState) SUB_STATE="$value" ;;
      Job) UNIT_JOB="$value" ;;
    esac
  done <<<"$output"
  return 0
}

# Operator reset: clears lease/failures/NEEDS_OPERATOR; keeps actions history.
do_reset() {
  local now
  now="$(date +%s)"

  state_load || exit 2
  ensure_observe_fields "$now"
  S_PHASE="HEALTHY"
  S_CONSECUTIVE_FAILURES=0
  S_CONSECUTIVE_RECOVERY_FAILURES=0
  S_LAST_FAILURE_REASON=""
  S_LAST_FAILURE_EPOCH=0
  S_NEEDS_OPERATOR_REASON=""
  S_NEXT_ACTION_EPOCH=0
  S_LAST_ACTION_TS=0
  S_LAST_ACTION_KIND=""
  S_LAST_RESTART_EPOCH=0
  S_LAST_ROLLBACK_EPOCH=0
  clear_lease
  if [[ -f "$MAINTENANCE_FILE" ]]; then
    printf '0\n' >"$MAINTENANCE_FILE" 2>/dev/null || true
  fi
  S_MAINTENANCE_UNTIL=0
  state_save || exit 2
  record_event "manual" "reset" "operator reset at $now: cleared lease/failures/NEEDS_OPERATOR/action metadata (in-window actions history kept: ${S_ACTIONS_LAST_HOUR:-none})"
  echo "PASS: recovery state reset to HEALTHY (manual)"
  exit 0
}

# OnFailure entry: record the event and state only; never act.
do_onfailure() {
  local now

  now="$(date +%s)"
  state_load || exit 2
  ensure_observe_fields "$now"
  S_ONFAILURE_EVENTS=$((S_ONFAILURE_EVENTS + 1))
  if [[ "$S_PHASE" == "HEALTHY" || "$S_PHASE" == "UNKNOWN" || -z "$S_PHASE" ]]; then
    S_PHASE="DEGRADED"
    S_LAST_FAILURE_REASON="OnFailure event: $SERVICE failed"
    S_LAST_FAILURE_EPOCH="$now"
  fi
  state_save || exit 2
  record_event "onfailure" "onfailure_recorded" "OnFailure for $SERVICE recorded only; controller decides actions (phase=$S_PHASE lease=${S_LEASE_OWNER:-none})"
  echo "PASS: OnFailure recorded only (no action; phase=$S_PHASE)"
  exit 0
}

# Perform one recovery action (restart or rollback) while holding the lock,
# release the lock for the long operation, guarded by the active lease, then
# reacquire the lock and record the verified result.
perform_action() {
  local action="${1:?action required}"
  local now action_start duration action_rc=0 verify_ok=0
  local old_active_check="" reason="" log_file=""

  now="$(date +%s)"
  prune_actions "$now"
  S_ACTIONS_LAST_HOUR="${S_ACTIONS_LAST_HOUR:+$S_ACTIONS_LAST_HOUR }$now"
  S_LAST_ACTION_TS="$now"
  S_LAST_ACTION_KIND="$action"
  S_NEXT_ACTION_EPOCH=0
  S_LAST_HEALTH_SUMMARY="$HEALTH_SUMMARY"
  if [[ "$action" == "rollback" ]]; then
    S_PHASE="ROLLBACKING"
    S_LAST_ROLLBACK_EPOCH="$now"
    S_LEASE_EXPIRES=$((now + ROLLBACK_TIMEOUT + LEASE_GRACE))
  else
    S_PHASE="RECOVERING"
    S_LAST_RESTART_EPOCH="$now"
    S_LEASE_EXPIRES=$((now + RESTART_TIMEOUT + LEASE_GRACE))
  fi
  S_LEASE_OWNER="controller"
  S_LEASE_PID="$$"
  S_LEASE_STARTED="$now"
  S_LEASE_ACTION="$action"
  state_save || exit 2
  record_event "controller" "action_start" "$action (failures=$S_CONSECUTIVE_FAILURES, recovery_failures=$S_CONSECUTIVE_RECOVERY_FAILURES, actions_last_hour=$S_ACTIONS_LAST_HOUR): $HEALTH_SUMMARY"
  echo "WARN: recovery action: $action (consecutive failures=$S_CONSECUTIVE_FAILURES, recovery failures=$S_CONSECUTIVE_RECOVERY_FAILURES)"

  # Long action runs without the lock; the active lease keeps other writers observing.
  release_lock
  action_start="$(date +%s)"
  if [[ "$action" == "rollback" ]]; then
    mkdir -p "$LOG_DIR" 2>/dev/null || true
    log_file="$LOG_DIR/rollback-action-${now}.log"
    RECOVERY_LOCK_HELD=1 timeout --kill-after=15 "$ROLLBACK_TIMEOUT" "$ROOT/rollback.sh" >"$log_file" 2>&1 || action_rc=$?
  else
    timeout --kill-after=15 "$RESTART_TIMEOUT" systemctl restart "$SERVICE" >/dev/null 2>&1 || action_rc=$?
  fi
  duration=$(( $(date +%s) - action_start ))

  # Verify the action result.
  if [[ "$action" == "rollback" ]]; then
    old_active_check="$(read_old_active)"
    if (( action_rc == 0 )) && [[ "$old_active_check" == "active" ]]; then
      verify_ok=1
    fi
  else
    collect_health
    # `systemctl restart` can return non-zero on a oneshot unit even when the stack actually recovered (for
    # example a worker container killed externally beforehand, or a stop helper racing OnFailure). The live
    # health of all four ranks is the authoritative result; keep action_rc in the audit detail.
    if (( HEALTH_OK )); then
      verify_ok=1
    fi
  fi

  if ! acquire_lock 20 0.25; then
    echo "FAIL: could not reacquire recovery lock after $action; lease expires at $S_LEASE_EXPIRES" >&2
    exit 2
  fi
  state_load || exit 2
  clear_lease
  if (( verify_ok )); then
    if [[ "$action" == "rollback" ]]; then
      S_PHASE="ROLLED_BACK"
    else
      S_PHASE="HEALTHY"
    fi
    S_CONSECUTIVE_FAILURES=0
    S_CONSECUTIVE_RECOVERY_FAILURES=0
    S_LAST_SUCCESS_EPOCH="$(date +%s)"
    S_NEXT_ACTION_EPOCH=0
    S_NEEDS_OPERATOR_REASON=""
    state_save || exit 2
    record_event "controller" "action_success" "$action succeeded in ${duration}s (old_active=${old_active_check:-n/a}; $HEALTH_SUMMARY)"
    echo "PASS: recovery action $action succeeded in ${duration}s ($HEALTH_SUMMARY)"
    exit 0
  fi

  S_CONSECUTIVE_RECOVERY_FAILURES=$((S_CONSECUTIVE_RECOVERY_FAILURES + 1))
  reason="$action rc=$action_rc in ${duration}s; old_active=${old_active_check:-n/a}; $HEALTH_SUMMARY"
  if [[ "$action" == "rollback" ]]; then
    S_PHASE="NEEDS_OPERATOR"
    S_NEXT_ACTION_EPOCH=0
    S_NEEDS_OPERATOR_REASON="rollback failed: $reason"
    state_save || exit 2
    record_event "controller" "action_failed" "rollback failed: $reason; NEEDS_OPERATOR (log=$log_file)"
    echo "FAIL: rollback failed ($reason); NEEDS_OPERATOR"
    exit 2
  fi
  if (( S_CONSECUTIVE_RECOVERY_FAILURES >= MAX_RECOVERY_FAILURES )); then
    if [[ "$AUTO_ROLLBACK" != "0" ]]; then
      S_PHASE="COOLDOWN"
      S_NEXT_ACTION_EPOCH=$(( $(date +%s) + 30 ))
      state_save || exit 2
      record_event "controller" "action_failed" "restart failed ($reason); recovery failures=$S_CONSECUTIVE_RECOVERY_FAILURES >= $MAX_RECOVERY_FAILURES; AUTO_ROLLBACK=$AUTO_ROLLBACK queued for next cycle"
      echo "FAIL: restart failed ($reason); recovery failures=$S_CONSECUTIVE_RECOVERY_FAILURES; AUTO_ROLLBACK queued"
      exit 2
    fi
    S_PHASE="NEEDS_OPERATOR"
    S_NEXT_ACTION_EPOCH=0
    S_NEEDS_OPERATOR_REASON="consecutive recovery failures >= $MAX_RECOVERY_FAILURES: $reason"
    state_save || exit 2
    record_event "controller" "action_failed" "restart failed ($reason); recovery failures=$S_CONSECUTIVE_RECOVERY_FAILURES >= $MAX_RECOVERY_FAILURES; NEEDS_OPERATOR"
    echo "FAIL: NEEDS_OPERATOR after $S_CONSECUTIVE_RECOVERY_FAILURES failed recovery actions ($reason)"
    exit 2
  fi
  S_PHASE="COOLDOWN"
  S_NEXT_ACTION_EPOCH=$(( S_LAST_ACTION_TS + MIN_RESTART_INTERVAL ))
  state_save || exit 2
  record_event "controller" "action_failed" "restart failed ($reason); recovery failures=$S_CONSECUTIVE_RECOVERY_FAILURES; next_action_epoch=$S_NEXT_ACTION_EPOCH"
  echo "FAIL: restart failed ($reason); cooldown until $S_NEXT_ACTION_EPOCH"
  exit 2
}

# Timer entry: observe, evaluate, and act at most once per invocation.
run_timer() {
  local now maint="" marker_value="" changed=0 prev_phase="" remaining=0
  local old_active="" unit_enabled="" action="restart" action_count=0 oldest="" ts=""

  now="$(date +%s)"
  state_load || exit 2
  if [[ "$S_STATE_CORRUPT" == "1" ]]; then
    cp -p "$STATE_FILE" "$STATE_FILE.corrupt.$now" 2>/dev/null || true
    record_event "controller" "state_corrupt" "state file unreadable; backed up to $STATE_FILE.corrupt.$now and reset"
    S_STATE_EXISTS=0
  fi

  # Record/refresh the AUTO_HEAL observation window (first_enabled_epoch + 24h)
  # and the controller liveness heartbeat on every timer run, even in steady HEALTHY.
  ensure_observe_fields "$now"
  S_LAST_HEARTBEAT_EPOCH="$now"
  S_LAST_HEARTBEAT_AT="$(date -Is)"
  state_save || exit 2

  # Active lease: another writer is acting; observe only. Expired lease: reclaim.
  if [[ -n "$S_LEASE_OWNER" ]]; then
    if (( S_LEASE_EXPIRES > now )); then
      record_event "controller" "lease_active_skip" "active lease owner=$S_LEASE_OWNER action=$S_LEASE_ACTION pid=$S_LEASE_PID expires=$S_LEASE_EXPIRES; observe only"
      echo "PASS: observe-only (active lease owner=$S_LEASE_OWNER action=$S_LEASE_ACTION expires=$S_LEASE_EXPIRES)"
      exit 0
    fi
    record_event "controller" "lease_reclaimed" "expired lease owner=$S_LEASE_OWNER action=$S_LEASE_ACTION pid=$S_LEASE_PID expired_at=$S_LEASE_EXPIRES; taking over"
    clear_lease
    LEASE_CLEARED=1
  fi

  # The old stack is active: a rollback happened; never restart the new stack over it.
  old_active="$(read_old_active)"
  if [[ "$old_active" == "active" ]]; then
    prev_phase="$S_PHASE"
    changed=0
    if [[ "$S_PHASE" != "ROLLED_BACK" ]]; then
      S_PHASE="ROLLED_BACK"
      changed=1
    fi
    if (( S_CONSECUTIVE_FAILURES != 0 )); then
      S_CONSECUTIVE_FAILURES=0
      changed=1
    fi
    if (( S_CONSECUTIVE_RECOVERY_FAILURES != 0 )); then
      S_CONSECUTIVE_RECOVERY_FAILURES=0
      changed=1
    fi
    if [[ "$S_NEXT_ACTION_EPOCH" != "0" ]]; then
      S_NEXT_ACTION_EPOCH=0
      changed=1
    fi
    if (( changed || LEASE_CLEARED || S_STATE_EXISTS == 0 )); then
      state_save || exit 2
      if [[ "$prev_phase" != "ROLLED_BACK" ]]; then
        record_event "controller" "rolled_back" "old service $OLD_SERVICE is active; observe only"
      fi
    fi
    echo "PASS: observe-only (rolled back; $OLD_SERVICE active)"
    exit 0
  fi

  # NEEDS_OPERATOR is sticky until the operator runs --reset (no further actions,
  # including rollback retries after a failed rollback).
  if [[ "$S_PHASE" == "NEEDS_OPERATOR" ]]; then
    if (( LEASE_CLEARED )); then
      state_save || exit 2
    fi
    echo "FAIL: NEEDS_OPERATOR (${S_NEEDS_OPERATOR_REASON:-operator action required}); no automatic actions until --reset"
    exit 2
  fi

  # Maintenance window (state field or manual stop marker): observe only.
  maint="$S_MAINTENANCE_UNTIL"
  if [[ -f "$MAINTENANCE_FILE" ]]; then
    marker_value="$(tr -d ' \r\n' <"$MAINTENANCE_FILE" 2>/dev/null || true)"
    if [[ "$marker_value" =~ ^[0-9]+$ ]] && (( marker_value > maint )); then
      maint="$marker_value"
    fi
  fi
  if (( maint > now )); then
    changed=0
    if [[ "$S_MAINTENANCE_UNTIL" != "$maint" ]]; then
      S_MAINTENANCE_UNTIL="$maint"
      changed=1
    fi
    if (( changed || LEASE_CLEARED || S_STATE_EXISTS == 0 )); then
      state_save || exit 2
    fi
    echo "PASS: observe-only (maintenance until $maint)"
    exit 0
  fi

  # Disabled/masked new unit (e.g. after rollback): never auto-start.
  unit_enabled="$(read_unit_enabled)"
  if [[ "$unit_enabled" == "disabled" || "$unit_enabled" == "masked" ]]; then
    changed=0
    if [[ "$S_PHASE" != "DEGRADED" ]]; then
      S_PHASE="DEGRADED"
      changed=1
    fi
    if [[ "$S_LAST_FAILURE_REASON" != "unit disabled/masked: $unit_enabled" ]]; then
      S_LAST_FAILURE_REASON="unit disabled/masked: $unit_enabled"
      changed=1
    fi
    if (( changed || LEASE_CLEARED || S_STATE_EXISTS == 0 )); then
      state_save || exit 2
      record_event "controller" "unit_disabled" "unit $SERVICE is $unit_enabled; observe only (no restart)"
    fi
    echo "PASS: observe-only (unit $SERVICE is $unit_enabled; not restarting)"
    exit 0
  fi

  # An in-flight systemd job/transition means someone else is starting/stopping it.
  read_unit_show
  # A cleanly stopped unit (systemctl stop) is operator intent: never auto-restart it.
  if [[ "$ACTIVE_STATE" == "inactive" ]]; then
    changed=0
    if [[ "$S_PHASE" != "DEGRADED" ]]; then
      S_PHASE="DEGRADED"
      changed=1
    fi
    if [[ "$S_LAST_FAILURE_REASON" != "unit inactive/stopped; observe only" ]]; then
      S_LAST_FAILURE_REASON="unit inactive/stopped; observe only"
      changed=1
    fi
    if (( changed || LEASE_CLEARED || S_STATE_EXISTS == 0 )); then
      state_save || exit 2
    fi
    echo "PASS: observe-only (unit $SERVICE is inactive/stopped; not restarting)"
    exit 0
  fi
  if [[ "$ACTIVE_STATE" == "activating" || "$ACTIVE_STATE" == "deactivating" || "$ACTIVE_STATE" == "reloading" || -n "$UNIT_JOB" ]]; then
    echo "PASS: observe-only (systemd $SERVICE state=${ACTIVE_STATE:-?} substate=${SUB_STATE:-?} job=${UNIT_JOB:-none})"
    exit 0
  fi

  collect_health
  prev_health_summary="$S_LAST_HEALTH_SUMMARY"
  S_LAST_HEALTH_SUMMARY="$HEALTH_SUMMARY"

  if (( DRAINING )); then
    changed=0
    if [[ "$S_PHASE" != "DEGRADED" ]]; then
      S_PHASE="DEGRADED"
      changed=1
    fi
    if [[ "$S_LAST_FAILURE_REASON" != "draining in progress" ]]; then
      S_LAST_FAILURE_REASON="draining in progress"
      changed=1
    fi
    if (( changed || LEASE_CLEARED || S_STATE_EXISTS == 0 )); then
      state_save || exit 2
    fi
    echo "PASS: observe-only (rank 0 draining: $HEALTH_SUMMARY)"
    exit 0
  fi

  if (( HEALTH_OK )); then
    prev_phase="$S_PHASE"
    changed=0
    if [[ "$S_PHASE" != "HEALTHY" ]]; then
      S_PHASE="HEALTHY"
      changed=1
    fi
    if (( S_CONSECUTIVE_FAILURES != 0 )); then
      S_CONSECUTIVE_FAILURES=0
      changed=1
    fi
    if (( S_CONSECUTIVE_RECOVERY_FAILURES != 0 )); then
      S_CONSECUTIVE_RECOVERY_FAILURES=0
      changed=1
    fi
    if [[ -n "$S_LEASE_OWNER" ]]; then
      clear_lease
      changed=1
    fi
    if [[ "$S_NEXT_ACTION_EPOCH" != "0" ]]; then
      S_NEXT_ACTION_EPOCH=0
      changed=1
    fi
    if [[ -n "$S_NEEDS_OPERATOR_REASON" ]]; then
      S_NEEDS_OPERATOR_REASON=""
      changed=1
    fi
    if [[ "$S_LAST_SUCCESS_EPOCH" != "$now" ]]; then
      S_LAST_SUCCESS_EPOCH="$now"
      changed=1
    fi
    if [[ "$prev_health_summary" != "$HEALTH_SUMMARY" ]]; then
      changed=1
    fi
    if (( changed || LEASE_CLEARED || S_STATE_EXISTS == 0 )); then
      state_save || exit 2
      if [[ "$prev_phase" != "HEALTHY" ]]; then
        record_event "controller" "healthy" "health recovered: $HEALTH_SUMMARY"
      fi
    fi
    echo "PASS: healthy ($HEALTH_SUMMARY)"
    exit 0
  fi

  # Unhealthy check.
  S_CONSECUTIVE_FAILURES=$((S_CONSECUTIVE_FAILURES + 1))
  S_LAST_FAILURE_REASON="$HEALTH_SUMMARY"
  S_LAST_FAILURE_EPOCH="$now"
  prev_phase="$S_PHASE"
  if [[ "$prev_phase" == "HEALTHY" || "$prev_phase" == "UNKNOWN" || -z "$prev_phase" ]]; then
    record_event "controller" "degraded" "unhealthy ($S_CONSECUTIVE_FAILURES/$FAILURE_THRESHOLD): $HEALTH_SUMMARY"
  fi
  if [[ "$S_PHASE" != "NEEDS_OPERATOR" && "$S_PHASE" != "COOLDOWN" ]]; then
    S_PHASE="DEGRADED"
  fi
  if (( S_CONSECUTIVE_FAILURES < FAILURE_THRESHOLD )); then
    state_save || exit 2
    echo "WARN: degraded ($S_CONSECUTIVE_FAILURES/$FAILURE_THRESHOLD): $HEALTH_SUMMARY"
    exit 1
  fi
  if [[ "$AUTO_HEAL_MODE" == "disabled" ]]; then
    state_save || exit 2
    record_event "controller" "observe_only" "AUTO_HEAL=0 disabled: failure threshold reached, no action ($HEALTH_SUMMARY)"
    echo "WARN: AUTO_HEAL=0 observe-only; no action ($HEALTH_SUMMARY)"
    exit 1
  fi
  if [[ "$AUTO_HEAL_MODE" == "observe" ]] && (( now < S_OBSERVE_UNTIL_EPOCH )); then
    remaining=$(( S_OBSERVE_UNTIL_EPOCH - now ))
    state_save || exit 2
    record_event "controller" "observe_only" "AUTO_HEAL=observe window active: first_enabled_epoch=$S_FIRST_ENABLED_EPOCH observe_until_epoch=$S_OBSERVE_UNTIL_EPOCH remaining=${remaining}s; failure threshold reached, no action ($HEALTH_SUMMARY)"
    echo "WARN: AUTO_HEAL=observe observe-only (observation window remaining ${remaining}s until $S_OBSERVE_UNTIL_EPOCH); no action ($HEALTH_SUMMARY)"
    exit 1
  fi

  # Decide restart vs rollback vs NEEDS_OPERATOR.
  if (( S_CONSECUTIVE_RECOVERY_FAILURES >= MAX_RECOVERY_FAILURES )); then
    if [[ "$AUTO_ROLLBACK" == "0" ]]; then
      S_PHASE="NEEDS_OPERATOR"
      S_NEXT_ACTION_EPOCH=0
      if [[ -z "$S_NEEDS_OPERATOR_REASON" ]]; then
        S_NEEDS_OPERATOR_REASON="consecutive recovery failures >= $MAX_RECOVERY_FAILURES"
      fi
      state_save || exit 2
      record_event "controller" "needs_operator" "needs operator: $S_NEEDS_OPERATOR_REASON ($HEALTH_SUMMARY)"
      echo "FAIL: NEEDS_OPERATOR ($S_NEEDS_OPERATOR_REASON); no further automatic actions"
      exit 2
    fi
    action="rollback"
  else
    action="restart"
  fi
  if [[ "$S_PHASE" == "NEEDS_OPERATOR" && "$action" != "rollback" ]]; then
    state_save || exit 2
    echo "FAIL: NEEDS_OPERATOR ($S_NEEDS_OPERATOR_REASON); no further automatic actions"
    exit 2
  fi

  prune_actions "$now"
  action_count=0
  for ts in $S_ACTIONS_LAST_HOUR; do
    action_count=$((action_count + 1))
  done
  if (( action_count >= MAX_ACTIONS_PER_HOUR )); then
    oldest="$(printf '%s\n' $S_ACTIONS_LAST_HOUR | sort -n | head -n1)"
    S_NEXT_ACTION_EPOCH=$(( oldest + 3600 ))
    if [[ "$S_PHASE" != "COOLDOWN" ]]; then
      record_event "controller" "circuit_open" "global breaker: $action_count actions in last hour >= $MAX_ACTIONS_PER_HOUR; next action after $S_NEXT_ACTION_EPOCH"
    fi
    S_PHASE="COOLDOWN"
    state_save || exit 2
    echo "WARN: global circuit breaker open ($action_count/$MAX_ACTIONS_PER_HOUR actions in 1h); cooldown until $S_NEXT_ACTION_EPOCH"
    exit 1
  fi
  if [[ "$action" == "restart" ]] && (( S_LAST_ACTION_TS > 0 && now - S_LAST_ACTION_TS < MIN_RESTART_INTERVAL )); then
    S_NEXT_ACTION_EPOCH=$(( S_LAST_ACTION_TS + MIN_RESTART_INTERVAL ))
    if [[ "$S_PHASE" != "COOLDOWN" ]]; then
      record_event "controller" "cooldown" "min restart interval ${MIN_RESTART_INTERVAL}s not elapsed; next_action_epoch=$S_NEXT_ACTION_EPOCH"
    fi
    S_PHASE="COOLDOWN"
    state_save || exit 2
    echo "WARN: cooldown (next $action not before $S_NEXT_ACTION_EPOCH)"
    exit 1
  fi

  perform_action "$action"
}

# Parse CLI options.
parse_args() {
  local arg

  for arg in "$@"; do
    case "$arg" in
      --timer|--once) MODE="timer"; MODE_SOURCE="timer" ;;
      --on-failure) MODE="onfailure"; MODE_SOURCE="onfailure" ;;
      --reset) MODE="reset"; MODE_SOURCE="manual" ;;
      -h|--help) usage; exit 0 ;;
      *)
        echo "FAIL: unknown option: $arg (try --help)" >&2
        exit 2
        ;;
    esac
  done
}

# Entry point.
main() {
  parse_args "$@"
  if ! have python3; then
    echo "FAIL: python3 is required for recovery state JSON" >&2
    exit 2
  fi
  resolve_workers
  mkdir -p "$STATE_DIR" "$LOG_DIR" 2>/dev/null || true

  if ! acquire_lock; then
    S_PHASE="UNKNOWN"
    record_event "$MODE_SOURCE" "busy_skip" "recovery lock $LOCK_FILE held; busy-skip"
    echo "WARN: recovery busy-skip (lock held); nothing done"
    exit 0
  fi
  trap cleanup_on_exit EXIT

  case "$MODE" in
    reset) do_reset ;;
    onfailure) do_onfailure ;;
    timer) run_timer ;;
  esac
}

main "$@"
