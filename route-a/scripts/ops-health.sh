#!/usr/bin/env bash
# -----------------------------------------------------------------------------
# ops-health.sh — periodic read-only ops health and threshold report entry.
#
# Checks (read-only 【无需回滚】; writes nothing):
#   1. failed systemd units (`systemctl --failed`): route-a managed unit -> FAIL,
#      other host units -> WARN (names in detail).
#   2. timer liveness: active + enabled + last trigger age for the 7 contract
#      timers plus dsv41-ops-health.timer (daily timers allow 26h, others 5-15min).
#   3. recovery controller heartbeat: state/recovery.json last_heartbeat_epoch
#      (fallback updated_epoch) freshness <= 900s and action-field consistency.
#   4. telemetry freshness: cost-telemetry, cache-history and observer latest
#      file mtime (300s / 900s / 120s).
#   5. cost/capacity thresholds: root disk >=70% WARN / >=80% FAIL; kvcache
#      >=70% quota WARN / >=85% quota FAIL; optional unit-cost-report --check.
#
# Usage: ops-health.sh [--once|--check] [--self-test]
# Exit codes: 0 PASS, 1 WARN, 2 FAIL (PASS/WARN are expected periodic outcomes).
# -----------------------------------------------------------------------------
set -euo pipefail

readonly SCRIPT_PATH="$(readlink -f "${BASH_SOURCE[0]}" 2>/dev/null || printf '%s' "${BASH_SOURCE[0]}")"
BASE_DIR="${OPS_BASE_DIR:-/root/route-a-1214}"
STATE_DIR="${OPS_STATE_DIR:-$BASE_DIR/state}"
LOG_DIR="${OPS_LOG_DIR:-$BASE_DIR/logs}"
SYSTEMCTL_BIN="${OPS_SYSTEMCTL_BIN:-systemctl}"
DF_BIN="${OPS_DF_BIN:-df}"
KVCACHE_DIR="${OPS_KVCACHE_DIR:-$BASE_DIR/kvcache}"
KVCACHE_QUOTA_GIB="${OPS_KVCACHE_QUOTA_GIB:-}"
LOCAL_SH="${OPS_LOCAL_SH:-$BASE_DIR/scripts/local.sh}"
COST_TELEMETRY_DIR="${OPS_COST_TELEMETRY_DIR:-$STATE_DIR/cost-telemetry}"
CACHE_HISTORY_DIR="${OPS_CACHE_HISTORY_DIR:-$STATE_DIR/cache-history}"
OBSERVER_DIR="${OPS_OBSERVER_DIR:-$STATE_DIR/observer}"
RECOVERY_STATE_FILE="${OPS_RECOVERY_STATE_FILE:-$STATE_DIR/recovery.json}"
RECOVERY_MAX_AGE_SECONDS="${OPS_RECOVERY_MAX_AGE_SECONDS:-900}"
COST_STALE_SECONDS="${OPS_COST_STALE_SECONDS:-300}"
CACHE_STALE_SECONDS="${OPS_CACHE_STALE_SECONDS:-900}"
OBSERVER_STALE_SECONDS="${OPS_OBSERVER_STALE_SECONDS:-120}"
ROOT_WARN_PCT="${OPS_ROOT_WARN_PCT:-70}"
ROOT_FAIL_PCT="${OPS_ROOT_FAIL_PCT:-80}"
KVCACHE_WARN_PCT="${OPS_KVCACHE_WARN_PCT:-70}"
KVCACHE_FAIL_PCT="${OPS_KVCACHE_FAIL_PCT:-85}"
RUN_COST_CHECK="${OPS_RUN_COST_CHECK:-1}"
ALLOW_MISSING_RECOVERY="${OPS_ALLOW_MISSING_RECOVERY:-0}"
ALLOW_MISSING_TELEMETRY="${OPS_ALLOW_MISSING_TELEMETRY:-0}"
UNIT_COST_REPORT="${OPS_UNIT_COST_REPORT:-$BASE_DIR/ops/dsv41-unit-cost-report.sh}"
OPS_NOW_EPOCH="${OPS_NOW_EPOCH:-}"
UPTIME_OVERRIDE="${OPS_UPTIME_OVERRIDE:-}"

readonly -a TIMER_NAMES=(
  dsv41-route-a-recovery.timer
  dsv41-route-a-observer.timer
  dsv41-route-a-readiness.timer
  dsv41-route-a-drift.timer
  dsv41-cost-sampler.timer
  dsv41-prompt-cache-history.timer
  dsv41-storage-inventory.timer
  dsv41-ops-health.timer
)
# Max allowed age between timer triggers (seconds).
timer_max_age() {
  case "${1:-}" in
    dsv41-route-a-recovery.timer) printf '900' ;;
    dsv41-route-a-observer.timer) printf '300' ;;
    dsv41-cost-sampler.timer) printf '300' ;;
    dsv41-prompt-cache-history.timer) printf '900' ;;
    *) printf '93600' ;;
  esac
}

PASS_COUNT=0
WARN_COUNT=0
FAIL_COUNT=0
PYTHON_BIN=""

record_pass() { PASS_COUNT=$((PASS_COUNT + 1)); printf '[PASS] %s\n' "$*"; }
record_warn() { WARN_COUNT=$((WARN_COUNT + 1)); printf '[WARN] %s\n' "$*"; }
record_fail() { FAIL_COUNT=$((FAIL_COUNT + 1)); printf '[FAIL] %s\n' "$*"; }
record_info() { printf '[INFO] %s\n' "$*"; }

find_python() {
  local candidate
  for candidate in "${OPS_PYTHON_BIN:-}" python3 python; do
    [[ -n "$candidate" ]] || continue
    if command -v "$candidate" >/dev/null 2>&1 && "$candidate" -c 'import sys' >/dev/null 2>&1; then
      printf '%s
' "$candidate"
      return 0
    fi
  done
  return 1
}

now_epoch() {
  if [[ -n "$OPS_NOW_EPOCH" ]]; then
    printf '%s\n' "$OPS_NOW_EPOCH"
  else
    date +%s
  fi
}

# Monotonic clock in microseconds (for systemd LastTriggerUSecMonotonic).
now_monotonic_us() {
  if [[ -n "$UPTIME_OVERRIDE" ]]; then
    printf '%.0f\n' "$(awk -v s="$UPTIME_OVERRIDE" 'BEGIN { printf "%.0f", s * 1000000 }')"
    return 0
  fi
  if [[ -r /proc/uptime ]]; then
    awk '{ printf "%.0f", $1 * 1000000 }' /proc/uptime
    return 0
  fi
  printf '0\n'
}

# systemctl show formats LastTriggerUSecMonotonic as a human duration
# ("3h 41min 24.116062s") on real systemd, while test fixtures may emit
# microseconds digits; normalize both forms to microseconds.
parse_monotonic_us() {
  awk '{
    total = 0
    for (i = 1; i <= NF; i++) {
      tok = $i
      if (tok ~ /^[0-9]+$/) { total += tok; continue }
      if (tok ~ /^[0-9.]+h$/) { v = substr(tok, 1, length(tok) - 1); total += v * 3600000000 }
      else if (tok ~ /^[0-9.]+min$/) { v = substr(tok, 1, length(tok) - 3); total += v * 60000000 }
      else if (tok ~ /^[0-9.]+ms$/) { v = substr(tok, 1, length(tok) - 2); total += v * 1000 }
      else if (tok ~ /^[0-9.]+us$/) { v = substr(tok, 1, length(tok) - 2); total += v }
      else if (tok ~ /^[0-9.]+s$/) { v = substr(tok, 1, length(tok) - 1); total += v * 1000000 }
    }
    printf "%.0f\n", total
  }'
}

resolve_kvcache_quota() {
  if [[ -n "$KVCACHE_QUOTA_GIB" ]]; then
    printf '%s\n' "$KVCACHE_QUOTA_GIB"
    return 0
  fi
  if [[ -r "$LOCAL_SH" ]]; then
    local value
    value="$(bash -c 'set +u; source "$1" >/dev/null 2>&1; printf "%s" "${PROMPT_DISK_GIB:-}"' _ "$LOCAL_SH" 2>/dev/null || true)"
    if [[ "$value" =~ ^[1-9][0-9]*$ ]]; then
      printf '%s\n' "$value"
      return 0
    fi
  fi
  printf '200\n'
}

# 1) Failed systemd units.
check_failed_units() {
  if ! command -v "$SYSTEMCTL_BIN" >/dev/null 2>&1; then
    record_warn "SYSTEMD unavailable: $SYSTEMCTL_BIN not found; failed-unit check skipped"
    return 0
  fi
  local raw units=() unit managed=0
  raw="$("$SYSTEMCTL_BIN" --failed --no-legend --plain --no-pager 2>/dev/null || true)"
  while IFS= read -r unit; do
    [[ -n "$unit" ]] || continue
    units+=("$unit")
    case "$unit" in
      dsv41-route-a*|dsv41-cost-sampler*|dsv41-prompt-cache-history*|dsv41-storage-inventory*|dsv41-ops-*|dsv41-api-whitelist*|dsv41-host-whitelist*)
        managed=1 ;;
    esac
  done < <(printf '%s\n' "$raw" | awk '{print $1}' | grep -v '^$' || true)
  if (( ${#units[@]} == 0 )); then
    record_pass "FAILED_UNITS none"
  elif (( managed == 1 )); then
    record_fail "FAILED_UNITS route-a managed unit(s) failed: ${units[*]}"
  else
    record_warn "FAILED_UNITS host unit(s) failed (non route-a): ${units[*]}"
  fi
}

# 2) Timer liveness: active + enabled + last trigger age.
check_timers() {
  if ! command -v "$SYSTEMCTL_BIN" >/dev/null 2>&1; then
    record_warn "TIMERS unavailable: $SYSTEMCTL_BIN not found; timer liveness check skipped"
    return 0
  fi
  local now_mono timer show_unit active file_state last_us age max_age
  now_mono="$(now_monotonic_us)"
  local bad=0
  for timer in "${TIMER_NAMES[@]}"; do
    # Query one timer at a time: `systemctl show` does not keep a fixed property
    # order across unit blocks (LastTriggerUSecMonotonic can precede Id), so a
    # bulk multi-unit parse would shift values between timers.
    show_unit="$("$SYSTEMCTL_BIN" show -p Id -p ActiveState -p UnitFileState -p LastTriggerUSecMonotonic \
      "$timer" 2>/dev/null || true)"
    active="$(printf '%s\n' "$show_unit" | sed -n 's/^ActiveState=//p' | head -n 1)"
    file_state="$(printf '%s\n' "$show_unit" | sed -n 's/^UnitFileState=//p' | head -n 1)"
    last_us="$(printf '%s\n' "$show_unit" | sed -n 's/^LastTriggerUSecMonotonic=//p' | head -n 1)"
    if [[ -n "$last_us" && ! "$last_us" =~ ^[0-9]+$ ]]; then
      last_us="$(printf '%s\n' "$last_us" | parse_monotonic_us)"
    fi
    if [[ -z "$active" ]]; then
      record_warn "TIMER $timer missing=1"
      bad=1
      continue
    fi
    if [[ "$active" != "active" ]]; then
      record_warn "TIMER $timer active_state=$active expected=active"
      bad=1
    fi
    case "$file_state" in
      enabled|static|enabled-runtime|"") ;;
      *)
        record_warn "TIMER $timer unit_file_state=$file_state expected=enabled"
        bad=1
        ;;
    esac
    max_age="$(timer_max_age "$timer")"
    if [[ "$last_us" =~ ^[0-9]+$ ]] && (( last_us > 0 )) && (( now_mono > 0 )); then
      age=$(( (now_mono - last_us) / 1000000 ))
      if (( age > max_age )); then
        record_warn "TIMER $timer stale last_trigger_age=${age}s > ${max_age}s"
        bad=1
      fi
    else
      # Never triggered (or monotonic clock unavailable): allow fresh boots only.
      local uptime_s=""
      if [[ -n "$UPTIME_OVERRIDE" ]]; then uptime_s="$UPTIME_OVERRIDE";
      elif [[ -r /proc/uptime ]]; then uptime_s="$(awk '{print int($1)}' /proc/uptime)"; fi
      if [[ "$uptime_s" =~ ^[0-9]+$ ]] && (( uptime_s > max_age )); then
        record_warn "TIMER $timer never_triggered uptime=${uptime_s}s > ${max_age}s"
        bad=1
      fi
    fi
  done
  if (( bad == 0 )); then
    record_pass "TIMERS active=enabled last_trigger_fresh (${#TIMER_NAMES[@]} timers)"
  fi
}

# 3) Recovery controller heartbeat + state consistency.
check_recovery_state() {
  if [[ ! -r "$RECOVERY_STATE_FILE" ]]; then
    if [[ "$ALLOW_MISSING_RECOVERY" == "1" ]]; then
      record_info "RECOVERY state missing (allowed by fixture): $RECOVERY_STATE_FILE"
    else
      record_warn "RECOVERY state missing: $RECOVERY_STATE_FILE"
    fi
    return 0
  fi
  if ! PYTHON_BIN="$(find_python)"; then
    record_warn "RECOVERY python3/python unavailable; cannot parse $RECOVERY_STATE_FILE"
    return 0
  fi
  local now out rc=0
  now="$(now_epoch)"
  out="$("$PYTHON_BIN" - "$RECOVERY_STATE_FILE" "$now" <<'PY' 2>/dev/null || true
import json
import sys

path, now = sys.argv[1], int(sys.argv[2])
try:
    doc = json.load(open(path, encoding="utf-8"))
except Exception as exc:
    print("ERROR parse %s" % exc)
    sys.exit(0)
if not isinstance(doc, dict):
    print("ERROR not-an-object")
    sys.exit(0)
hb = doc.get("last_heartbeat_epoch")
if not hb:
    hb = doc.get("updated_epoch", 0)
try:
    hb = int(hb or 0)
except Exception:
    hb = 0
age = max(0, now - hb) if hb > 0 else -1
phase = doc.get("phase", "UNKNOWN")
inconsistent = []
if int(doc.get("last_action_ts", 0) or 0) == 0:
    if str(doc.get("last_action_kind", "") or ""):
        inconsistent.append("last_action_kind")
    if int(doc.get("last_restart_epoch", 0) or 0) > 0:
        inconsistent.append("last_restart_epoch")
    if int(doc.get("last_rollback_epoch", 0) or 0) > 0:
        inconsistent.append("last_rollback_epoch")
stale_actions = []
for item in doc.get("actions_last_hour", []) or []:
    try:
        ts = int(item)
    except Exception:
        continue
    if now - ts >= 3600:
        stale_actions.append(ts)
print("OK phase=%s hb=%s age=%s inconsistent=%s stale_actions=%d" % (
    phase, hb, age, ",".join(inconsistent) or "none", len(stale_actions)))
PY
)"
  case "$out" in
    OK*)
      local phase hb age inconsistent stale_actions max_age
      phase="$(printf '%s\n' "$out" | sed -n 's/.*phase=\([^ ]*\).*/\1/p')"
      hb="$(printf '%s\n' "$out" | sed -n 's/.*hb=\([0-9]*\).*/\1/p')"
      age="$(printf '%s\n' "$out" | sed -n 's/.*age=\(-\{0,1\}[0-9]*\).*/\1/p')"
      inconsistent="$(printf '%s\n' "$out" | sed -n 's/.*inconsistent=\([^ ]*\).*/\1/p')"
      stale_actions="$(printf '%s\n' "$out" | sed -n 's/.*stale_actions=\([0-9]*\).*/\1/p')"
      if (( hb <= 0 )); then
        record_warn "RECOVERY heartbeat missing phase=$phase"
      elif (( age > RECOVERY_MAX_AGE_SECONDS )); then
        record_warn "RECOVERY controller stale phase=$phase heartbeat_age=${age}s > ${RECOVERY_MAX_AGE_SECONDS}s"
      else
        record_pass "RECOVERY heartbeat fresh phase=$phase age=${age}s"
      fi
      if [[ "$inconsistent" != "none" ]]; then
        record_warn "RECOVERY state inconsistent last_action_ts=0 but ${inconsistent} set"
      fi
      if [[ "$stale_actions" =~ ^[0-9]+$ ]] && (( stale_actions > 0 )); then
        record_warn "RECOVERY actions_last_hour has ${stale_actions} stale (>1h) entries"
      fi
      ;;
    ERROR*)
      record_warn "RECOVERY state unreadable: ${out#ERROR }"
      ;;
    *)
      record_warn "RECOVERY state check produced no result"
      ;;
  esac
}

# 4) Telemetry freshness (latest mtime per stream).
check_telemetry_freshness() {
  local now stream dir pattern max_age mtime age
  now="$(now_epoch)"
  local -a specs=(
    "cost-telemetry:$COST_TELEMETRY_DIR:*.jsonl:$COST_STALE_SECONDS"
    "cache-history:$CACHE_HISTORY_DIR:*.jsonl:$CACHE_STALE_SECONDS"
    "observer:$OBSERVER_DIR:*.jsonl.gz:$OBSERVER_STALE_SECONDS"
  )
  local spec
  for spec in "${specs[@]}"; do
    IFS=':' read -r stream dir pattern max_age <<<"$spec"
    if [[ ! -d "$dir" ]]; then
      if [[ "$ALLOW_MISSING_TELEMETRY" == "1" ]]; then
        record_info "TELEMETRY $stream dir missing (allowed by fixture): $dir"
      else
        record_warn "TELEMETRY $stream dir missing: $dir"
      fi
      continue
    fi
    mtime="$(find "$dir" -maxdepth 1 -type f -name "$pattern" -printf '%T@\n' 2>/dev/null | sort -n | tail -n 1 || true)"
    if [[ -z "$mtime" ]]; then
      if [[ "$ALLOW_MISSING_TELEMETRY" == "1" ]]; then
        record_info "TELEMETRY $stream no samples yet (allowed by fixture): $dir"
      else
        record_warn "TELEMETRY $stream has no samples in $dir"
      fi
      continue
    fi
    age="$(awk -v now="$now" -v m="$mtime" 'BEGIN { d = now - int(m); if (d < 0) d = 0; printf "%d", d }')"
    if (( age > max_age )); then
      record_warn "TELEMETRY $stream stale age=${age}s > ${max_age}s ($dir)"
    else
      record_pass "TELEMETRY $stream fresh age=${age}s"
    fi
  done
}

# 5) Cost/capacity thresholds (root disk, kvcache quota, optional unit-cost check).
check_thresholds() {
  local df_out pct
  if command -v "$DF_BIN" >/dev/null 2>&1; then
    df_out="$("$DF_BIN" -P / 2>/dev/null || true)"
    pct="$(printf '%s\n' "$df_out" | awk 'NR==2 { gsub("%", "", $5); print $5 }')"
    if [[ "$pct" =~ ^[0-9]+$ ]]; then
      if (( pct >= ROOT_FAIL_PCT )); then
        record_fail "THRESHOLD root_disk used_pct=${pct}% >= fail=${ROOT_FAIL_PCT}%"
      elif (( pct >= ROOT_WARN_PCT )); then
        record_warn "THRESHOLD root_disk used_pct=${pct}% >= warn=${ROOT_WARN_PCT}%"
      else
        record_pass "THRESHOLD root_disk used_pct=${pct}% warn=${ROOT_WARN_PCT}% fail=${ROOT_FAIL_PCT}%"
      fi
    else
      record_warn "THRESHOLD root_disk unparseable df output"
    fi
  else
    record_warn "THRESHOLD root_disk df unavailable: $DF_BIN"
  fi

  local quota_gib quota_bytes bytes=0 usage_pct
  quota_gib="$(resolve_kvcache_quota)"
  if [[ -d "$KVCACHE_DIR" ]]; then
    bytes="$(find "$KVCACHE_DIR" -xdev -type f -printf '%s\n' 2>/dev/null | awk '{ s += $1 } END { printf "%.0f", s + 0 }')"
    quota_bytes=$(( quota_gib * 1024 * 1024 * 1024 ))
    usage_pct="$(awk -v b="$bytes" -v q="$quota_bytes" 'BEGIN { if (q > 0) printf "%.1f", b * 100 / q; else printf "0.0" }')"
    if awk -v p="$usage_pct" -v t="$KVCACHE_FAIL_PCT" 'BEGIN { exit !(p + 0 >= t + 0) }'; then
      record_fail "THRESHOLD kvcache used_pct=${usage_pct}% >= fail=${KVCACHE_FAIL_PCT}% quota=${quota_gib}GiB bytes=$bytes"
    elif awk -v p="$usage_pct" -v t="$KVCACHE_WARN_PCT" 'BEGIN { exit !(p + 0 >= t + 0) }'; then
      record_warn "THRESHOLD kvcache used_pct=${usage_pct}% >= warn=${KVCACHE_WARN_PCT}% quota=${quota_gib}GiB bytes=$bytes"
    else
      record_pass "THRESHOLD kvcache used_pct=${usage_pct}% warn=${KVCACHE_WARN_PCT}% fail=${KVCACHE_FAIL_PCT}% quota=${quota_gib}GiB bytes=$bytes"
    fi
  else
    record_warn "THRESHOLD kvcache dir missing: $KVCACHE_DIR"
  fi

  if [[ "$RUN_COST_CHECK" == "1" ]] && [[ -x "$UNIT_COST_REPORT" ]]; then
    local out rc=0
    out="$("$UNIT_COST_REPORT" --check 2>&1)" || rc=$?
    case "$rc" in
      0) record_pass "REPORT unit-cost-report check PASS" ;;
      1) record_warn "REPORT unit-cost-report check WARN: $(printf '%s\n' "$out" | tail -n 1)" ;;
      *) record_fail "REPORT unit-cost-report check FAIL(rc=$rc): $(printf '%s\n' "$out" | tail -n 1)" ;;
    esac
  else
    record_info "REPORT unit-cost-report check skipped (RUN_COST_CHECK=$RUN_COST_CHECK wrapper=$UNIT_COST_REPORT)"
  fi
}

run_checks() {
  PASS_COUNT=0
  WARN_COUNT=0
  FAIL_COUNT=0
  check_failed_units
  check_timers
  check_recovery_state
  check_telemetry_freshness
  check_thresholds
  local status rc
  if (( FAIL_COUNT > 0 )); then
    status="FAIL"; rc=2
  elif (( WARN_COUNT > 0 )); then
    status="WARN"; rc=1
  else
    status="PASS"; rc=0
  fi
  printf 'SUMMARY ops-health status=%s pass=%d warn=%d fail=%d readonly=1\n' \
    "$status" "$PASS_COUNT" "$WARN_COUNT" "$FAIL_COUNT"
  return "$rc"
}

run_self_test() {
  local tmp mock passed=0 failed=0
  tmp="$(mktemp -d "${TMPDIR:-/tmp}/dsv41-ops-health-selftest.XXXXXX")" || return 2
  mock="$tmp/bin"
  mkdir -p "$mock" "$tmp/base/state/cost-telemetry" "$tmp/base/state/cache-history" \
    "$tmp/base/state/observer" "$tmp/base/kvcache" "$tmp/base/logs"
  local now
  now="$(date +%s)"
  printf '{"ts":"x","epoch":%s}\n' "$now" >"$tmp/base/state/cost-telemetry/$(date +%Y%m%d).jsonl"
  printf '{"ts":"x","epoch":%s}\n' "$now" >"$tmp/base/state/cache-history/$(date +%Y%m%d).jsonl"
  printf 'x\n' >"$tmp/base/state/observer/$(date +%Y-%m-%d).jsonl.gz"
  printf 'k' >"$tmp/base/kvcache/snap.tfsnap"
  printf '{"phase":"HEALTHY","last_heartbeat_epoch":%s,"updated_epoch":%s,"last_action_ts":0,"last_action_kind":"","actions_last_hour":[]}\n' \
    "$now" "$now" >"$tmp/base/state/recovery.json"

  if ! python3 -c 'import sys' >/dev/null 2>&1; then
    if command -v python >/dev/null 2>&1; then
      printf '#!/usr/bin/env bash
exec python "$@"
' >"$mock/python3"
      chmod +x "$mock/python3"
    fi
  fi
  cat >"$mock/systemctl" <<'MOCK_SC'
#!/usr/bin/env bash
if [[ "${1:-}" == "--failed" ]]; then
  printf '%s\n' "${MOCK_FAILED_UNITS:-}"
  exit 0
fi
if [[ "${1:-}" == "show" ]]; then
  shift
  local_us="${MOCK_LAST_TRIGGER_US:-0}"
  t="${!#}"
  if [[ "${MOCK_MISSING_TIMER:-}" == "$t" ]]; then
    exit 0
  fi
  # Mirror real systemctl show: LastTriggerUSecMonotonic precedes Id in the block.
  if [[ -n "${MOCK_LAST_TRIGGER_MONO:-}" ]]; then
    echo "LastTriggerUSecMonotonic=$MOCK_LAST_TRIGGER_MONO"
  else
    echo "LastTriggerUSecMonotonic=$local_us"
  fi
  echo "Id=$t"
  echo "ActiveState=${MOCK_TIMER_ACTIVE:-active}"
  echo "SubState=waiting"
  echo "UnitFileState=enabled"
  exit 0
fi
exit 0
MOCK_SC
  cat >"$mock/df" <<'MOCK_DF'
#!/usr/bin/env bash
printf 'Filesystem 1024-blocks Used Available Capacity Mounted on\n'
printf '/dev/mock 100000 50000 50000 %s%% /\n' "${MOCK_DF_PCT:-42}"
MOCK_DF
  chmod +x "$mock/systemctl" "$mock/df"

  run_case() {
    local name="$1" expect_rc="$2" expect_pattern="$3"
    local out rc=0
    shift 3
    out="$(env PATH="$mock:$PATH" OPS_BASE_DIR="$tmp/base" OPS_STATE_DIR="$tmp/base/state" \
      OPS_LOG_DIR="$tmp/base/logs" OPS_SYSTEMCTL_BIN="$mock/systemctl" OPS_DF_BIN="$mock/df" \
      OPS_KVCACHE_DIR="$tmp/base/kvcache" OPS_KVCACHE_QUOTA_GIB=200 \
      OPS_COST_TELEMETRY_DIR="$tmp/base/state/cost-telemetry" \
      OPS_CACHE_HISTORY_DIR="$tmp/base/state/cache-history" \
      OPS_OBSERVER_DIR="$tmp/base/state/observer" \
      OPS_RECOVERY_STATE_FILE="$tmp/base/state/recovery.json" \
      OPS_ROOT_WARN_PCT=70 OPS_ROOT_FAIL_PCT=80 OPS_KVCACHE_WARN_PCT=70 OPS_KVCACHE_FAIL_PCT=85 \
      OPS_RUN_COST_CHECK=0 OPS_NOW_EPOCH="$now" OPS_UPTIME_OVERRIDE=100000 \
      MOCK_LAST_TRIGGER_US="$((100000 * 1000000 - 60000000))" \
      "$@" bash "$SCRIPT_PATH" --once 2>&1)" || rc=$?
    if [[ "$rc" != "$expect_rc" ]] || ! grep -q -- "$expect_pattern" <<<"$out"; then
      printf '[FAIL] SELF-TEST case=%s rc=%s expected=%s pattern=%s\n' "$name" "$rc" "$expect_rc" "$expect_pattern"
      printf '%s\n' "$out" | sed 's/^/    /'
      failed=$((failed + 1))
    else
      printf '[PASS] SELF-TEST case=%s\n' "$name"
      passed=$((passed + 1))
    fi
  }

  run_case "healthy_pass" 0 "SUMMARY ops-health status=PASS"
  run_case "human_monotonic_pass" 0 "SUMMARY ops-health status=PASS" MOCK_LAST_TRIGGER_MONO="27h 46min 39s"
  run_case "host_unit_warn" 1 "host unit(s) failed" MOCK_FAILED_UNITS="vncserver@1.service x 1 loaded failed failed fixture"
  run_case "route_a_unit_fail" 2 "route-a managed unit(s) failed" MOCK_FAILED_UNITS="dsv41-cost-sampler.service x 1 loaded failed failed fixture"
  run_case "timer_inactive_warn" 1 "active_state=inactive" MOCK_TIMER_ACTIVE=inactive
  run_case "timer_missing_warn" 1 "missing=1" MOCK_MISSING_TIMER="dsv41-route-a-observer.timer"
  run_case "telemetry_stale_warn" 1 "TELEMETRY cost-telemetry stale" OPS_NOW_EPOCH="$((now + 3600))" OPS_UPTIME_OVERRIDE=100000 MOCK_LAST_TRIGGER_US="$((100000 * 1000000 - 60000000))"
  run_case "disk_fail" 2 "root_disk used_pct=85%" MOCK_DF_PCT=85

  rm -rf -- "$tmp"
  if (( failed > 0 )); then
    printf 'SELF-TEST FAIL ops-health passed=%d failed=%d\n' "$passed" "$failed" >&2
    return 2
  fi
  printf 'SELF-TEST PASS ops-health (%d/%d cases)\n' "$passed" "$((passed + failed))"
  return 0
}

main() {
  local arg
  for arg in "$@"; do
    case "$arg" in
      --once|--check) ;;
      --self-test)
        run_self_test
        exit $?
        ;;
      -h|--help)
        sed -n '2,22p' "$SCRIPT_PATH" | sed 's/^# \{0,1\}//'
        exit 0
        ;;
      *)
        printf 'FAIL ops-health: unknown argument: %s\n' "$arg" >&2
        exit 2
        ;;
    esac
  done
  run_checks
}

main "$@"
