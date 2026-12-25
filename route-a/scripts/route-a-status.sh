#!/usr/bin/env bash
# -----------------------------------------------------------------------------
# route-a-status.sh — read-only status view for the single recovery controller
# and the daily readiness gate.
#
# 【无需回滚】Read-only: reads state/recovery.json, logs/recovery-events.jsonl,
# state/maintenance.until and state/readiness-status.json; writes nothing.
#
# Shows: phase, consecutive failures, recovery failures, actions in the last
# hour, last action, next action, maintenance window, active lease, AUTO_HEAL
# observation window (mode/first_enabled/observe_until/remaining), last health
# summary (requests_running/requests_waiting), readiness summary, and the last
# N recovery events.
#
# Usage: ./route-a-status.sh [--json]
# Exit codes: 0 PASS (HEALTHY/ROLLED_BACK), 1 WARN (DEGRADED/COOLDOWN/UNKNOWN),
#             2 FAIL (NEEDS_OPERATOR).
# -----------------------------------------------------------------------------
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "$(readlink -f "${BASH_SOURCE[0]}")")" && pwd -P)"
ROOT="${STATUS_ROOT:-$(cd -- "$SCRIPT_DIR/.." && pwd -P)}"
STATE_DIR="${STATUS_STATE_DIR:-$ROOT/state}"
LOG_DIR="${STATUS_LOG_DIR:-$ROOT/logs}"
STATE_FILE="${STATUS_STATE_FILE:-$STATE_DIR/recovery.json}"
EVENTS_FILE="${STATUS_EVENTS_FILE:-$LOG_DIR/recovery-events.jsonl}"
READINESS_FILE="${STATUS_READINESS_FILE:-$STATE_DIR/readiness-status.json}"
MAINTENANCE_FILE="${STATUS_MAINTENANCE_FILE:-$STATE_DIR/maintenance.until}"
RECENT_EVENTS="${STATUS_RECENT_EVENTS:-5}"
JSON_MODE=0

# Print usage from the header comment block.
usage() {
  awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0"
}

parse_args() {
  local arg

  for arg in "$@"; do
    case "$arg" in
      --json) JSON_MODE=1 ;;
      -h|--help) usage; exit 0 ;;
      *)
        echo "FAIL: unknown option: $arg (try --help)" >&2
        exit 2
        ;;
    esac
  done
}

main() {
  local rc=0

  parse_args "$@"
  if ! command -v python3 >/dev/null 2>&1; then
    echo "FAIL: python3 is required to read status JSON" >&2
    exit 2
  fi
  STATUS_STATE_FILE="$STATE_FILE" STATUS_EVENTS_FILE="$EVENTS_FILE" \
    STATUS_READINESS_FILE="$READINESS_FILE" STATUS_MAINTENANCE_FILE="$MAINTENANCE_FILE" \
    STATUS_RECENT_EVENTS="$RECENT_EVENTS" STATUS_JSON_MODE="$JSON_MODE" \
    python3 - <<'PY' || rc=$?
import json
import os
import sys
import time
from datetime import datetime

state_path = os.environ["STATUS_STATE_FILE"]
events_path = os.environ["STATUS_EVENTS_FILE"]
readiness_path = os.environ["STATUS_READINESS_FILE"]
maintenance_path = os.environ["STATUS_MAINTENANCE_FILE"]
recent_n = int(os.environ.get("STATUS_RECENT_EVENTS", "5"))
json_mode = os.environ.get("STATUS_JSON_MODE", "0") == "1"


def load_json(path):
    try:
        with open(path, encoding="utf-8") as fh:
            return json.load(fh)
    except Exception:
        return None


def stamp(epoch):
    try:
        value = int(epoch)
    except Exception:
        return "n/a"
    if value <= 0:
        return "none"
    return "%s (%ss)" % (datetime.fromtimestamp(value).astimezone().isoformat(timespec="seconds"), value)


state = load_json(state_path)
readiness = load_json(readiness_path)
events = []
if os.path.isfile(events_path):
    try:
        with open(events_path, encoding="utf-8") as fh:
            lines = fh.readlines()[-recent_n:]
        for line in lines:
            line = line.strip()
            if not line:
                continue
            try:
                events.append(json.loads(line))
            except Exception:
                events.append({"event": "unparsed", "detail": line[:200]})
    except Exception:
        events = []

maintenance_marker = 0
if os.path.isfile(maintenance_path):
    try:
        maintenance_marker = int(open(maintenance_path, encoding="utf-8").read().strip() or "0")
    except Exception:
        maintenance_marker = 0

if state is None:
    phase = "UNKNOWN"
    state = {
        "phase": phase,
        "consecutive_failures": 0,
        "consecutive_recovery_failures": 0,
        "actions_last_hour": [],
        "next_action_epoch": 0,
        "maintenance_until": 0,
        "active_lease": {},
        "first_enabled_epoch": 0,
        "observe_until_epoch": 0,
        "auto_heal_mode": "unknown",
        "observing": False,
    }
else:
    phase = str(state.get("phase", "UNKNOWN"))

if json_mode:
    print(json.dumps({"state": state, "readiness": readiness, "recent_events": events,
                      "maintenance_marker": maintenance_marker}, ensure_ascii=False, indent=2))
    if phase == "NEEDS_OPERATOR":
        sys.exit(2)
    sys.exit(0 if phase in ("HEALTHY", "ROLLED_BACK") else 1)

now = int(time.time())
lease = state.get("active_lease") if isinstance(state.get("active_lease"), dict) else {}
lease_text = "none"
if lease:
    try:
        expires = int(lease.get("expires_epoch") or 0)
    except Exception:
        expires = 0
    lease_text = "owner=%s action=%s pid=%s started=%s expires=%s (%s)" % (
        lease.get("owner", "?"), lease.get("action", "?"), lease.get("pid", "?"),
        stamp(lease.get("started_epoch", 0)), stamp(expires),
        "active" if expires > now else "expired")
maintenance_until = state.get("maintenance_until", 0) or 0
try:
    maintenance_until = max(int(maintenance_until), int(maintenance_marker))
except Exception:
    maintenance_until = int(maintenance_marker or 0)
actions = state.get("actions_last_hour") if isinstance(state.get("actions_last_hour"), list) else []
t0 = now - 3600
actions_recent = []
for item in actions:
    try:
        value = int(item)
    except Exception:
        continue
    if value > t0:
        actions_recent.append(value)

print("phase: %s%s" % (phase, "" if state_path and os.path.isfile(state_path) else " (no state file yet)"))
print("consecutive_failures: %s" % state.get("consecutive_failures", 0))
print("consecutive_recovery_failures: %s" % state.get("consecutive_recovery_failures", 0))
print("last_failure: %s (%s)" % (state.get("last_failure_reason", "") or "none", stamp(state.get("last_failure_epoch", 0))))
print("actions_last_hour: %s/%s %s" % (len(actions_recent), os.environ.get("STATUS_MAX_ACTIONS", "3"),
                                        [stamp(x) for x in actions_recent]))
print("last_action: kind=%s at=%s" % (state.get("last_action_kind", "") or "none", stamp(state.get("last_action_ts", 0))))
print("next_action: %s" % stamp(state.get("next_action_epoch", 0)))
print("maintenance_until: %s" % (stamp(maintenance_until) if maintenance_until else "none"))
print("active_lease: %s" % lease_text)
mode = str(state.get("auto_heal_mode") or "unknown")
try:
    first_enabled = int(state.get("first_enabled_epoch") or 0)
except Exception:
    first_enabled = 0
try:
    observe_until = int(state.get("observe_until_epoch") or 0)
except Exception:
    observe_until = 0
observing = (mode == "observe" and observe_until > now)
remaining = max(0, observe_until - now) if observe_until else 0
print("auto_heal: mode=%s observing=%s first_enabled=%s observe_until=%s remaining=%ss" % (
    mode, "true" if observing else "false", stamp(first_enabled),
    stamp(observe_until) if observe_until else "none", remaining))
print("last_health: %s" % (state.get("last_health_summary") or "none"))
if readiness is None:
    print("readiness: no status file yet")
else:
    print("readiness: %s at=%s (pass=%s warn=%s fail=%s)" % (
        readiness.get("overall", "?"), readiness.get("generated_at", "?"),
        (readiness.get("counts") or {}).get("pass", "?"),
        (readiness.get("counts") or {}).get("warn", "?"),
        (readiness.get("counts") or {}).get("fail", "?")))
print("recent_events (%d):" % len(events))
for event in events:
    print("  [%s] %s/%s phase=%s next=%s running=%s waiting=%s %s" % (
        event.get("ts", "?"), event.get("source", "?"), event.get("event", "?"),
        event.get("phase", "?"), event.get("next_action_epoch", 0),
        event.get("requests_running", "?"), event.get("requests_waiting", "?"),
        event.get("detail", "")))

if phase == "NEEDS_OPERATOR":
    print("FAIL: route-a recovery phase=NEEDS_OPERATOR (operator action required; use recovery-controller.sh --reset after fixing)")
    sys.exit(2)
if phase in ("HEALTHY", "ROLLED_BACK"):
    print("PASS: route-a recovery phase=%s" % phase)
    sys.exit(0)
print("WARN: route-a recovery phase=%s (observe/monitor; see recent events)" % phase)
sys.exit(1)
PY
  exit "$rc"
}

main "$@"
