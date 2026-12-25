#!/usr/bin/env bash
# Roll back to the original 1214-Uncensored service on all 4 Sparks.
# wlP9s9 is down on ranks 1-2, so the original unit gets a small drop-in forcing the
# always-up CX7 ring netdev for NCCL bootstrap (same SOCKET_IFNAME the new stack uses).
#
# Usage: ./rollback.sh [--dry-run] [--help]
#   --dry-run   read-only: print the rollback plan and exit 0 (【无需回滚】no writes)
#
# Safety:
#   * Real rollback takes the shared single-writer lock state/recovery.lock (flock when
#     available, mkdir fallback for test hosts). If the lock is held, or the recovery
#     controller has an unexpired active_lease, it logs a busy-skip event and exits 0.
#   * Before removing/overwriting the new unit or an existing drop-in it copies them to
#     state/rollback-backup/<timestamp>-<pid>/ so the action is reversible.
#   * Every real rollback appends audit events to logs/recovery-events.jsonl.
#   * The controller may invoke this script while it owns the lease; it exports
#     RECOVERY_LOCK_HELD=1 so this script does not deadlock on its own lock or busy-skip.
#   * Before touching the new stack, real rollback stops and disables ALL route-a
#     timers (rank0 7 contract timers + optional ops-health + rank3 probe timer);
#     any stop/disable failure is event-logged and fail-closed (NEEDS_OPERATOR).
#     It then writes state/recovery.json phase=ROLLBACKING,
#     then on success writes ROLLED_BACK (clearing any lease) + rollback_done, and on
#     failure writes NEEDS_OPERATOR with needs_operator_reason + rollback_failed.
#   * Exit codes: 0 PASS (or busy-skip WARN), 2 FAIL.
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "$(readlink -f "${BASH_SOURCE[0]}")")" && pwd -P)"
BASE="${ROLLBACK_BASE:-$SCRIPT_DIR}"
SYSTEMD_DIR="${ROLLBACK_SYSTEMD_DIR:-/etc/systemd/system}"
STATE_DIR="${ROLLBACK_STATE_DIR:-$BASE/state}"
LOG_DIR="${ROLLBACK_LOG_DIR:-$BASE/logs}"
EVENTS_FILE="${ROLLBACK_EVENTS_FILE:-$LOG_DIR/recovery-events.jsonl}"
LOCK_FILE="${ROLLBACK_LOCK_FILE:-$STATE_DIR/recovery.lock}"
STATE_FILE="${ROLLBACK_STATE_FILE:-$STATE_DIR/recovery.json}"

OLD_SERVICE="dsv41-flash-uncensored.service"
NEW_SERVICE="dsv41-route-a.service"
RECOVERY_TIMER="dsv41-route-a-recovery.timer"
readonly ROUTE_A_TIMERS=(
  dsv41-route-a-recovery.timer
  dsv41-route-a-observer.timer
  dsv41-route-a-readiness.timer
  dsv41-route-a-drift.timer
  dsv41-cost-sampler.timer
  dsv41-prompt-cache-history.timer
  dsv41-storage-inventory.timer
)
readonly ROUTE_A_OPTIONAL_TIMERS=(dsv41-ops-health.timer)
readonly RANK3_PROBE_TIMER="dsv41-route-a-probe.timer"
DROPIN_SOURCE="$BASE/systemd/dsv41-flash-uncensored.rollback-env.conf"
DROPIN_DIR="$SYSTEMD_DIR/dsv41-flash-uncensored.service.d"
DROPIN_TARGET="$DROPIN_DIR/zz-route-a-rollback.conf"
NEW_UNIT_TARGET="$SYSTEMD_DIR/dsv41-route-a.service"

DRY_RUN=0
LOCK_KIND=""

# Print usage from the header comment block.
usage() {
  awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0"
}

# Escape a string for a one-line JSON field.
json_escape() {
  local value="${1-}"

  value="${value//\\/\\\\}"
  value="${value//\"/\\\"}"
  value="${value//$'\t'/ }"
  printf '%s' "$value" | tr -d '\r\n'
}

# Append one audit event to logs/recovery-events.jsonl (best effort).
# Args: $1 — event; $2 — detail; $3 — phase label.
append_event() {
  local event="${1:?event required}"
  local detail="${2:-}"
  local phase="${3:-ROLLBACKING}"
  local line

  mkdir -p "$LOG_DIR" 2>/dev/null || return 0
  line="$(printf '{"ts":"%s","epoch":%s,"source":"rollback","event":"%s","phase":"%s","detail":"%s","pid":%s}' \
    "$(date -Is)" "$(date +%s)" "$(json_escape "$event")" "$(json_escape "$phase")" "$(json_escape "$detail")" "$$")"
  printf '%s\n' "$line" >>"$EVENTS_FILE" 2>/dev/null || true
  if command -v logger >/dev/null 2>&1; then
    logger -t dsv41-rollback -- "$event: $detail" 2>/dev/null || true
  fi
  return 0
}


# Resolve the rank3 probe host (WORKER3) from env or scripts/local.sh.
resolve_probe_host() {
  local local_sh="$BASE/scripts/local.sh" value=""

  if [[ -n "${ROLLBACK_PROBE_HOST:-}" ]]; then
    printf '%s\n' "$ROLLBACK_PROBE_HOST"
    return 0
  fi
  if [[ -r "$local_sh" ]]; then
    value="$(bash -c 'set +u; source "$1" >/dev/null 2>&1; printf "%s" "${WORKER3:-}"' _ "$local_sh" 2>/dev/null || true)"
  fi
  printf '%s\n' "$value"
}

# Stop and disable every route-a timer before switching stacks.
# Fail-closed: any failed stop/disable is recorded as an event and returns 1.
stop_all_route_a_timers() {
  local timer host q_timer
  local -a timers=("${ROUTE_A_TIMERS[@]}")

  for timer in "${ROUTE_A_OPTIONAL_TIMERS[@]}"; do
    if [[ -e "$SYSTEMD_DIR/$timer" || -L "$SYSTEMD_DIR/$timer" ]]; then
      timers+=("$timer")
    fi
  done
  for timer in "${timers[@]}"; do
    if ! systemctl stop "$timer" 2>/dev/null; then
      append_event "timer_stop_failed" "systemctl stop $timer failed" "ROLLBACKING"
      echo "FAIL: rollback could not stop timer $timer (fail-closed)" >&2
      return 1
    fi
    if ! systemctl disable "$timer" 2>/dev/null; then
      append_event "timer_disable_failed" "systemctl disable $timer failed" "ROLLBACKING"
      echo "FAIL: rollback could not disable timer $timer (fail-closed)" >&2
      return 1
    fi
  done
  host="$(resolve_probe_host)"
  if [[ -n "$host" ]]; then
    q_timer="$(printf '%q' "$RANK3_PROBE_TIMER")"
    if ! ssh -o BatchMode=yes -o ConnectTimeout=10 -o StrictHostKeyChecking=accept-new "$host" \
        "systemctl stop $q_timer && systemctl disable $q_timer" 2>/dev/null; then
      append_event "timer_stop_failed" "rank3 $host systemctl stop/disable $RANK3_PROBE_TIMER failed" "ROLLBACKING"
      echo "FAIL: rollback could not stop/disable $RANK3_PROBE_TIMER on $host (fail-closed)" >&2
      return 1
    fi
    append_event "rank3_probe_timer_stopped" "$host $RANK3_PROBE_TIMER stopped+disabled" "ROLLBACKING"
  else
    append_event "rank3_probe_timer_skipped" "WORKER3 not configured; rank3 probe timer not touched" "ROLLBACKING"
  fi
  return 0
}

# Print the rollback plan without touching anything (zero writes). 【无需回滚】
dry_run() {
  local stop_state="missing"
  local unit_state="missing"

  [[ -x "$BASE/stop.sh" ]] && stop_state="present"
  [[ -e "$NEW_UNIT_TARGET" || -L "$NEW_UNIT_TARGET" ]] && unit_state="present"
  echo "ROLLBACK_DRY_RUN $(date -Is)"
  echo "[dry-run] base=$BASE systemd_dir=$SYSTEMD_DIR state_dir=$STATE_DIR"
  echo "[dry-run] 0. systemctl stop/disable all route-a timers (rank0: ${ROUTE_A_TIMERS[*]} + optional ${ROUTE_A_OPTIONAL_TIMERS[*]}; rank3: $RANK3_PROBE_TIMER); write $STATE_FILE phase=ROLLBACKING"
  echo "[dry-run] 1. stop route-a containers via $BASE/stop.sh (${stop_state})"
  echo "[dry-run] 2. systemctl stop/disable $NEW_SERVICE; back up and remove $NEW_UNIT_TARGET (${unit_state}) -> $STATE_DIR/rollback-backup/"
  echo "[dry-run] 3. mkdir -p $DROPIN_DIR; back up existing target; install $DROPIN_SOURCE -> $DROPIN_TARGET"
  echo "[dry-run] 4. systemctl daemon-reload; systemctl enable $OLD_SERVICE; systemctl start $OLD_SERVICE"
  echo "[dry-run] 5. print systemctl is-active $OLD_SERVICE, docker ps old container, GET /health"
  echo "[dry-run] 6. state success=$STATE_FILE phase=ROLLED_BACK; failure phase=NEEDS_OPERATOR + needs_operator_reason; events rollback_done/rollback_failed"
  echo "PASS: rollback dry-run plan printed; nothing was stopped, started, or modified"
  exit 0
}

# Take the shared recovery lock. Returns 1 when busy.
acquire_lock() {
  mkdir -p "$STATE_DIR" 2>/dev/null || true
  if command -v flock >/dev/null 2>&1; then
    exec 9>>"$LOCK_FILE"
    if ! flock -n 9; then
      exec 9>&-
      return 1
    fi
    LOCK_KIND="flock"
    return 0
  fi
  # Portable fallback for hosts without flock(1) (e.g. Git Bash test hosts).
  if ! mkdir "$LOCK_FILE.d" 2>/dev/null; then
    return 1
  fi
  LOCK_KIND="mkdir"
  return 0
}

# Release the shared recovery lock taken by acquire_lock.
release_lock() {
  case "$LOCK_KIND" in
    flock) exec 9>&- ;;
    mkdir) rmdir "$LOCK_FILE.d" 2>/dev/null || true ;;
  esac
  LOCK_KIND=""
}

# True when state/recovery.json has an unexpired active_lease owned by another actor.
lease_active() {
  [[ -f "$STATE_FILE" ]] || return 1
  command -v python3 >/dev/null 2>&1 || return 1
  python3 - "$STATE_FILE" <<'PY'
import json
import sys
import time

try:
    with open(sys.argv[1], encoding="utf-8") as fh:
        state = json.load(fh)
except Exception:
    sys.exit(1)
lease = state.get("active_lease") if isinstance(state, dict) else None
if not isinstance(lease, dict):
    sys.exit(1)
try:
    expires = int(lease.get("expires_epoch") or 0)
except Exception:
    expires = 0
owner = lease.get("owner") or ""
if expires > int(time.time()) and owner != "rollback":
    sys.exit(0)
sys.exit(1)
PY
}

# Update state/recovery.json phase for controller/status visibility.
# Preserves existing fields; backs up the previous state to .bak and replaces atomically.
# ROLLBACKING preserves any caller active_lease; ROLLED_BACK clears it;
# NEEDS_OPERATOR preserves it (a controller caller still owns it until reacquire).
# Args: $1 — phase (ROLLBACKING|ROLLED_BACK|NEEDS_OPERATOR); $2 — reason.
update_recovery_state() {
  local phase="${1:?phase required}"
  local reason="${2:-}"
  local tmp=""
  local rc=0

  if ! command -v python3 >/dev/null 2>&1; then
    echo "WARN: python3 unavailable; $STATE_FILE not updated to phase=$phase" >&2
    return 0
  fi
  mkdir -p "$STATE_DIR" 2>/dev/null || return 1
  if [[ -f "$STATE_FILE" ]]; then
    cp -p "$STATE_FILE" "$STATE_FILE.bak" 2>/dev/null || true
  fi
  tmp="$(mktemp "$STATE_DIR/.recovery.json.rollback.XXXXXX" 2>/dev/null)" || return 1
  ROLLBACK_STATE_PATH="$STATE_FILE" ROLLBACK_PHASE="$phase" ROLLBACK_REASON="$reason" \
    python3 - "$tmp" <<'PY' || rc=$?
import json
import os
import sys
import time
from datetime import datetime

path = os.environ["ROLLBACK_STATE_PATH"]
phase = os.environ["ROLLBACK_PHASE"]
reason = os.environ.get("ROLLBACK_REASON", "")
doc = {}
if os.path.isfile(path):
    try:
        with open(path, encoding="utf-8") as fh:
            loaded = json.load(fh)
        if isinstance(loaded, dict):
            doc = loaded
    except Exception:
        doc = {}
now = int(time.time())
doc["schema"] = 1
doc["phase"] = phase
doc["updated_at"] = datetime.now().astimezone().isoformat(timespec="seconds")
doc["updated_epoch"] = now
lease = doc.get("active_lease") if isinstance(doc.get("active_lease"), dict) else {}
if phase == "ROLLBACKING":
    doc["needs_operator_reason"] = ""
elif phase == "ROLLED_BACK":
    doc["needs_operator_reason"] = ""
    doc["next_action_epoch"] = 0
    doc["last_rollback_epoch"] = now
    doc["active_lease"] = {}
elif phase == "NEEDS_OPERATOR":
    doc["needs_operator_reason"] = reason or "rollback failed"
    doc["next_action_epoch"] = 0
    doc["active_lease"] = lease
with open(sys.argv[1], "w", encoding="utf-8") as fh:
    json.dump(doc, fh, ensure_ascii=False, indent=2)
    fh.write("\n")
PY
  if (( rc != 0 )); then
    rm -f "$tmp" 2>/dev/null || true
    echo "WARN: could not write $STATE_FILE for phase=$phase" >&2
    return 1
  fi
  chmod 0644 "$tmp" 2>/dev/null || true
  if ! mv -f "$tmp" "$STATE_FILE"; then
    rm -f "$tmp" 2>/dev/null || true
    echo "WARN: could not replace $STATE_FILE" >&2
    return 1
  fi
  return 0
}

# Back up an existing file before it is removed or overwritten.
# Args: $1 — source path; $2 — destination file name inside BACKUP_DIR.
backup_existing() {
  local source="${1:?source required}"
  local name="${2:?name required}"

  if [[ ! -e "$source" && ! -L "$source" ]]; then
    return 0
  fi
  mkdir -p "$BACKUP_DIR" || return 1
  cp -a "$source" "$BACKUP_DIR/$name" || return 1
  echo "ROLLBACK_BACKUP $source -> $BACKUP_DIR/$name"
  return 0
}

# Record a failed rollback and exit 2.
fail_rollback() {
  local message="${1:?message required}"

  update_recovery_state "NEEDS_OPERATOR" "rollback failed: $message" || true
  append_event "rollback_failed" "$message" "NEEDS_OPERATOR"
  echo "FAIL: rollback failed: $message" >&2
  exit 2
}

# Parse CLI options.
parse_args() {
  local arg

  for arg in "$@"; do
    case "$arg" in
      --dry-run) DRY_RUN=1 ;;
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
  local rc=0 old_state=""
  local run_epoch backup_epoch

  parse_args "$@"
  if (( DRY_RUN )); then
    dry_run
  fi

  # Read-only preflight: never stop the new stack if the rollback drop-in is missing.
  if [[ ! -r "$DROPIN_SOURCE" ]]; then
    echo "FAIL: rollback drop-in source missing or unreadable: $DROPIN_SOURCE" >&2
    exit 2
  fi

  if [[ "${RECOVERY_LOCK_HELD:-0}" == "1" ]]; then
    LOCK_KIND="inherited"
  else
    if ! acquire_lock; then
      append_event "rollback_busy_skip" "state/recovery.lock busy; rollback skipped" "ROLLBACKING"
      echo "WARN: rollback busy-skip (recovery lock held); nothing changed"
      exit 0
    fi
    trap 'release_lock' EXIT
    if lease_active; then
      append_event "rollback_busy_skip" "recovery controller lease active; rollback skipped" "RECOVERING"
      release_lock
      trap - EXIT
      echo "WARN: rollback busy-skip (recovery controller lease active); nothing changed"
      exit 0
    fi
  fi

  run_epoch="$(date +%s)"
  backup_epoch="$(date +%Y%m%d-%H%M%S)"
  BACKUP_DIR="$STATE_DIR/rollback-backup/$backup_epoch-$$"
  # Stop+disable ALL route-a timers (rank0 7 + optional ops-health + rank3 probe)
  # before changing stacks so none can relaunch or act during/after rollback;
  # stop only timers, never recovery.service (the controller may be the caller).
  # Fail-closed: a failed stop/disable aborts the rollback with NEEDS_OPERATOR.
  if ! stop_all_route_a_timers; then
    fail_rollback "could not stop/disable all route-a timers"
  fi
  update_recovery_state "ROLLBACKING" "rollback started (lock=${LOCK_KIND})" || true
  echo "ROLLBACK_START $(date -Is)"
  append_event "rollback_start" "dry_run=0 lock=${LOCK_KIND} base=$BASE" "ROLLBACKING"

  if [[ -x "$BASE/stop.sh" ]]; then
    # The lock/lease is already held by us or the controller: stop.sh must not take it.
    RECOVERY_LOCK_HELD=1 "$BASE/stop.sh" || true
  fi
  systemctl stop "$NEW_SERVICE" 2>/dev/null || true
  systemctl disable "$NEW_SERVICE" 2>/dev/null || true

  backup_existing "$NEW_UNIT_TARGET" "dsv41-route-a.service" || fail_rollback "could not back up $NEW_UNIT_TARGET"
  if [[ -e "$NEW_UNIT_TARGET" || -L "$NEW_UNIT_TARGET" ]]; then
    rm -f "$NEW_UNIT_TARGET" || fail_rollback "could not remove $NEW_UNIT_TARGET"
  fi
  backup_existing "$DROPIN_TARGET" "zz-route-a-rollback.conf" || fail_rollback "could not back up $DROPIN_TARGET"
  mkdir -p "$DROPIN_DIR" || fail_rollback "could not create $DROPIN_DIR"
  cp "$DROPIN_SOURCE" "$DROPIN_TARGET" || fail_rollback "could not install $DROPIN_TARGET"
  systemctl daemon-reload || fail_rollback "systemctl daemon-reload failed"
  systemctl enable "$OLD_SERVICE" >/dev/null 2>&1 || true
  if ! systemctl start "$OLD_SERVICE"; then
    fail_rollback "systemctl start $OLD_SERVICE failed"
  fi
  old_state="$(systemctl is-active "$OLD_SERVICE" 2>&1 || true)"
  echo "ROLLBACK_OLD_STATE=$old_state"
  docker ps --filter "name=dsv41-flash-unc-tf" --format "{{.Names}} {{.Image}} {{.Status}}" || true
  curl -s -m 5 http://127.0.0.1:8888/health || true
  echo
  echo "ROLLBACK_DONE $(date -Is)"
  update_recovery_state "ROLLED_BACK" "old_state=$old_state" || true
  append_event "rollback_done" "old_state=$old_state duration=$(( $(date +%s) - run_epoch ))s backup=${BACKUP_DIR}" "ROLLED_BACK"
  echo "PASS: rolled back to $OLD_SERVICE (state=$old_state)"
  exit 0
}

main "$@"
