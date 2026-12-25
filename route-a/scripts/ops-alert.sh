#!/usr/bin/env bash
# -----------------------------------------------------------------------------
# ops-alert.sh — OnFailure recorder for route-a cost/capacity/ops timers.
#
# Appends one JSON line with the current timestamp + `systemctl --failed`
# snapshot to logs/ops-alerts.jsonl and emits a daemon.err syslog line via
# logger. Never restarts, stops, or mutates any service; never prints API keys.
#
# Usage: ops-alert.sh [--self-test]
# Exit codes: 0 PASS (alert recorded), 2 FAIL (could not write the alert file).
# -----------------------------------------------------------------------------
set -euo pipefail

readonly SCRIPT_PATH="$(readlink -f "${BASH_SOURCE[0]}" 2>/dev/null || printf '%s' "${BASH_SOURCE[0]}")"
OPS_BASE_DIR="${OPS_BASE_DIR:-/root/route-a-1214}"
OPS_LOG_DIR="${OPS_LOG_DIR:-$OPS_BASE_DIR/logs}"
OPS_ALERT_FILE="${OPS_ALERT_FILE:-$OPS_LOG_DIR/ops-alerts.jsonl}"
SYSTEMCTL_BIN="${OPS_SYSTEMCTL_BIN:-systemctl}"
OPS_ALERT_SOURCE="${OPS_ALERT_SOURCE:-ops-failure}"

# Escape a string for a JSON string value.
json_escape() {
  local value="${1-}"
  value="${value//\\/\\\\}"
  value="${value//\"/\\\"}"
  value="${value//$'\t'/ }"
  printf '%s' "$value" | tr -d '\r\n'
}

# Collect failed unit names from systemctl, one per line.
collect_failed_units() {
  if ! command -v "$SYSTEMCTL_BIN" >/dev/null 2>&1; then
    return 0
  fi
  "$SYSTEMCTL_BIN" --failed --no-legend --plain --no-pager 2>/dev/null | awk '{print $1}' | grep -v '^$' || true
}

# Append one JSON alert record and log it; prints the alert file path.
record_alert() {
  local unit="${1:-}"
  local now_iso now_epoch host failed_csv failed_json="" line
  now_iso="$(date -Is)"
  now_epoch="$(date +%s)"
  host="$(hostname 2>/dev/null || echo unknown)"
  failed_csv="$(collect_failed_units | paste -sd, - 2>/dev/null || true)"
  local unit_name
  while IFS= read -r unit_name; do
    [[ -n "$unit_name" ]] || continue
    failed_json="${failed_json:+$failed_json, }"
    failed_json+="\"$(json_escape "$unit_name")\""
  done <<<"$(collect_failed_units)"
  mkdir -p "$(dirname -- "$OPS_ALERT_FILE")" || return 1
  line="$(printf '{"ts":"%s","epoch":%s,"host":"%s","source":"%s","event":"timer_failed","unit":"%s","failed_units":[%s]}' \
    "$(json_escape "$now_iso")" "$now_epoch" "$(json_escape "$host")" \
    "$(json_escape "$OPS_ALERT_SOURCE")" "$(json_escape "$unit")" "$failed_json")"
  printf '%s\n' "$line" >>"$OPS_ALERT_FILE" || return 1
  if command -v logger >/dev/null 2>&1; then
    logger -p daemon.err -t dsv41-ops -- "ops alert source=$OPS_ALERT_SOURCE unit=${unit:-unknown} failed_units=${failed_csv:-none}" 2>/dev/null || true
  fi
  printf '%s\n' "$OPS_ALERT_FILE"
}

run_self_test() {
  local tmp mock log rc=0
  tmp="$(mktemp -d "${TMPDIR:-/tmp}/dsv41-ops-alert-selftest.XXXXXX")" || return 2
  mock="$tmp/bin"
  log="$tmp/logger.log"
  mkdir -p "$mock"
  cat >"$mock/systemctl" <<'MOCK_SC'
#!/usr/bin/env bash
printf 'FAILED_UNIT_ONE.service x 1 loaded failed failed fixture\n'
MOCK_SC
  cat >"$mock/logger" <<'MOCK_LOGGER'
#!/usr/bin/env bash
printf '%s\n' "$*" >>"${MOCK_LOGGER_LOG:?}"
MOCK_LOGGER
  chmod +x "$mock/systemctl" "$mock/logger"
  if ! env PATH="$mock:$PATH" OPS_BASE_DIR="$tmp/base" OPS_LOG_DIR="$tmp/base/logs" \
      OPS_SYSTEMCTL_BIN="$mock/systemctl" MOCK_LOGGER_LOG="$log" \
      bash "$SCRIPT_PATH" >/dev/null 2>&1; then
    printf 'FAIL self-test: ops-alert exited non-zero\n' >&2
    rc=2
  fi
  local alert="$tmp/base/logs/ops-alerts.jsonl"
  if [[ ! -s "$alert" ]]; then
    printf 'FAIL self-test: ops-alerts.jsonl not written\n' >&2
    rc=2
  elif ! grep -q '"failed_units":\["FAILED_UNIT_ONE.service"\]' "$alert"; then
    printf 'FAIL self-test: failed_units snapshot missing\n' >&2
    rc=2
  elif ! grep -q '"epoch":[0-9]' "$alert"; then
    printf 'FAIL self-test: epoch missing\n' >&2
    rc=2
  elif ! grep -q 'dsv41-ops' "$log" 2>/dev/null; then
    printf 'FAIL self-test: logger not invoked\n' >&2
    rc=2
  fi
  rm -rf -- "$tmp"
  if (( rc == 0 )); then
    printf 'SELF-TEST PASS ops-alert (jsonl append + logger)\n'
  fi
  return "$rc"
}

main() {
  local arg unit=""
  for arg in "$@"; do
    case "$arg" in
      --self-test)
        run_self_test
        exit $?
        ;;
      -h|--help)
        sed -n '2,10p' "$SCRIPT_PATH" | sed 's/^# \{0,1\}//'
        exit 0
        ;;
      -*) echo "FAIL: unknown option: $arg" >&2; exit 2 ;;
      *) [[ -z "$unit" ]] || { echo "FAIL: too many arguments" >&2; exit 2; }; unit="$arg" ;;
    esac
  done
  if ! record_alert "$unit" >/dev/null; then
    printf 'FAIL ops-alert: could not append %s\n' "$OPS_ALERT_FILE" >&2
    exit 2
  fi
  printf 'PASS ops-alert: recorded failure snapshot in %s\n' "$OPS_ALERT_FILE"
}

main "$@"
