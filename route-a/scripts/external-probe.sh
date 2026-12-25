#!/usr/bin/env bash
# Route-A external synthetic probe (rank 3 / spark4, 60s timer).
# Checks the ring-network entry to rank0 API without any API key:
#   1) GET http://192.0.2.1:8888/health  -> expect HTTP 200 and status in {ok, draining, degraded}
#   2) GET http://192.0.2.1:8888/v1/models (no key) -> expect HTTP 401
# Results are appended to state/probe/YYYYMMDD.jsonl (own directory only; append rollback via truncate;
# old own files pruned by retention). No API key is read, used, printed or stored.
#
# Verdict / exit code: PASS=0, WARN=1, FAIL=2.
#   WARN: connectivity/timeout/other HTTP codes (ring path jitter must not stall the observer).
#   FAIL: health 200 with invalid status, health 5xx, or unauthenticated /v1/models returning 2xx.
#
# Usage: external-probe.sh [--once | --check | --self-test]
# Env overrides: PROBE_BASE_DIR, PROBE_STATE_DIR, PROBE_TARGET_BASE, PROBE_HEALTH_URL,
#   PROBE_MODELS_URL, PROBE_TIMEOUT, PROBE_KEEP_DAYS, PROBE_MAX_BYTES, PROBE_HOST_LABEL,
#   PROBE_NOW, PROBE_FIXTURE_DIR.
set -euo pipefail

SELF_PATH="${BASH_SOURCE[0]:-}"
if [[ -n "$SELF_PATH" ]]; then
  SCRIPT_DIR="$(cd "$(dirname "$SELF_PATH")" && pwd)"
  DEFAULT_BASE_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
else
  # Executed via `bash -s` over SSH stdin (read-only --check): fall back to the deployed path.
  DEFAULT_BASE_DIR="/root/route-a-1214"
fi
PROBE_BASE_DIR="${PROBE_BASE_DIR:-$DEFAULT_BASE_DIR}"
PROBE_STATE_DIR="${PROBE_STATE_DIR:-$PROBE_BASE_DIR/state/probe}"
TARGET_BASE="${PROBE_TARGET_BASE:-http://192.0.2.1:8888}"
HEALTH_URL="${PROBE_HEALTH_URL:-$TARGET_BASE/health}"
MODELS_URL="${PROBE_MODELS_URL:-$TARGET_BASE/v1/models}"
PROBE_TIMEOUT="${PROBE_TIMEOUT:-5}"
PROBE_KEEP_DAYS="${PROBE_KEEP_DAYS:-14}"
PROBE_MAX_BYTES="${PROBE_MAX_BYTES:-20971520}"
PROBE_HOST_LABEL="${PROBE_HOST_LABEL:-$(hostname 2>/dev/null || echo unknown)}"
PROBE_FIXTURE_DIR="${PROBE_FIXTURE_DIR:-}"
PROBE_NOW="${PROBE_NOW:-}"

# Per-cycle globals populated by fetch_* / evaluate_cycle
HEALTH_CODE="000"
HEALTH_RC=0
HEALTH_TIME="0"
HEALTH_MS="0.000"
HEALTH_STATUS=""
HEALTH_BODY_VALID=0
HEALTH_OK="false"
MODELS_CODE="000"
MODELS_RC=0
MODELS_TIME="0"
MODELS_MS="0.000"
MODELS_OK="false"
LEVEL="PASS"
CYCLE_RC=0
NOW_EPOCH=0
NOW_ISO=""
ALERT_NAMES=()
ALERT_JSONS=()
LINE_JSON=""

usage() {
  cat <<'EOF'
Usage: external-probe.sh [--once|--check|--self-test]
  --once       run one probe, append to state/probe/YYYYMMDD.jsonl (default)
  --check      run one probe read-only (no files written)
  --self-test  run built-in fixture tests in a temp dir
EOF
}

# Keep JSON strings safe without needing a JSON encoder for fixed-format fields.
sanitize() {
  printf '%s' "${1:-}" | tr -cd 'A-Za-z0-9_.:/@+-'
}

safe_host() {
  printf '%s' "${1:-unknown}" | tr -cd 'A-Za-z0-9_.-'
}

now_setup() {
  if [[ -n "$PROBE_NOW" ]]; then
    NOW_EPOCH="$(awk -v n="$PROBE_NOW" 'BEGIN{ printf "%.0f", n }')"
  else
    NOW_EPOCH="$(date +%s)"
  fi
  if NOW_ISO="$(date -u -d "@$NOW_EPOCH" +%Y-%m-%dT%H:%M:%SZ 2>/dev/null)"; then
    :
  else
    NOW_ISO="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  fi
}

parse_health_body() {
  local body="${1:-}"
  local flat raw_status
  flat="$(printf '%s' "$body" | tr '\n' ' ')"
  HEALTH_STATUS=""
  HEALTH_BODY_VALID=0
  if [[ "$flat" =~ \"status\"[[:space:]]*:[[:space:]]*\"([A-Za-z0-9_.-]*)\" ]]; then
    raw_status="${BASH_REMATCH[1]}"
    HEALTH_STATUS="$(sanitize "$raw_status")"
    HEALTH_BODY_VALID=1
  fi
}

fetch_health_live() {
  local out="" tail="" body="" code="000" time="0"
  HEALTH_RC=0
  out="$(curl --noproxy '*' -sS -m "$PROBE_TIMEOUT" -w $'\n%{http_code} %{time_total}' "$HEALTH_URL" 2>/dev/null)" || HEALTH_RC=$?
  if [[ "$out" == *$'\n'* ]]; then
    tail="${out##*$'\n'}"
    body="${out%$'\n'*}"
  else
    body="$out"
    tail=""
  fi
  if [[ "$tail" =~ ^([0-9]{3})\ ([0-9.]+)$ ]]; then
    code="${BASH_REMATCH[1]}"
    time="${BASH_REMATCH[2]}"
  fi
  if [[ "$HEALTH_RC" -ne 0 ]]; then
    code="000"
    time="0"
  fi
  HEALTH_CODE="$code"
  HEALTH_TIME="$time"
  parse_health_body "$body"
  HEALTH_MS="$(awk -v t="$time" 'BEGIN{ if (t == "") t = 0; printf "%.3f", t * 1000 }')"
}

fetch_health_fixture() {
  local code="000" body="" time="0"
  if [[ -f "$PROBE_FIXTURE_DIR/health.code" ]]; then
    code="$(tr -d '[:space:]' < "$PROBE_FIXTURE_DIR/health.code" 2>/dev/null || echo 000)"
  fi
  if [[ -f "$PROBE_FIXTURE_DIR/health.body" ]]; then
    body="$(cat "$PROBE_FIXTURE_DIR/health.body" 2>/dev/null || true)"
  fi
  if [[ -f "$PROBE_FIXTURE_DIR/health.time" ]]; then
    time="$(tr -d '[:space:]' < "$PROBE_FIXTURE_DIR/health.time" 2>/dev/null || echo 0)"
  fi
  if [[ ! "$code" =~ ^[0-9]{3}$ ]]; then
    code="000"
  fi
  HEALTH_RC=0
  HEALTH_CODE="$code"
  HEALTH_TIME="$time"
  parse_health_body "$body"
  HEALTH_MS="$(awk -v t="$time" 'BEGIN{ if (t == "") t = 0; printf "%.3f", t * 1000 }')"
}

fetch_models_live() {
  local out="" code="000" time="0"
  MODELS_RC=0
  out="$(curl --noproxy '*' -sS -m "$PROBE_TIMEOUT" -o /dev/null -w '%{http_code} %{time_total}' "$MODELS_URL" 2>/dev/null)" || MODELS_RC=$?
  if [[ "$out" =~ ^([0-9]{3})\ ([0-9.]+)$ ]]; then
    code="${BASH_REMATCH[1]}"
    time="${BASH_REMATCH[2]}"
  fi
  if [[ "$MODELS_RC" -ne 0 ]]; then
    code="000"
    time="0"
  fi
  MODELS_CODE="$code"
  MODELS_TIME="$time"
  MODELS_MS="$(awk -v t="$time" 'BEGIN{ if (t == "") t = 0; printf "%.3f", t * 1000 }')"
}

fetch_models_fixture() {
  local code="000" time="0"
  if [[ -f "$PROBE_FIXTURE_DIR/models.code" ]]; then
    code="$(tr -d '[:space:]' < "$PROBE_FIXTURE_DIR/models.code" 2>/dev/null || echo 000)"
  fi
  if [[ -f "$PROBE_FIXTURE_DIR/models.time" ]]; then
    time="$(tr -d '[:space:]' < "$PROBE_FIXTURE_DIR/models.time" 2>/dev/null || echo 0)"
  fi
  if [[ ! "$code" =~ ^[0-9]{3}$ ]]; then
    code="000"
  fi
  MODELS_RC=0
  MODELS_CODE="$code"
  MODELS_TIME="$time"
  MODELS_MS="$(awk -v t="$time" 'BEGIN{ if (t == "") t = 0; printf "%.3f", t * 1000 }')"
}

add_alert() {
  local level="$1" name="$2" msg="$3" safe_msg
  safe_msg="$(printf '%s' "$msg" | tr -cd 'A-Za-z0-9_ .,:/=+-' | cut -c1-200)"
  ALERT_NAMES+=("$name")
  ALERT_JSONS+=("$(printf '{"level":"%s","name":"%s","msg":"%s"}' "$level" "$name" "$safe_msg")")
  case "$level" in
    FAIL) LEVEL="FAIL"; CYCLE_RC=2 ;;
    WARN) if [[ "$LEVEL" != "FAIL" ]]; then LEVEL="WARN"; CYCLE_RC=1; fi ;;
  esac
}

evaluate_cycle() {
  LEVEL="PASS"
  CYCLE_RC=0
  ALERT_NAMES=()
  ALERT_JSONS=()
  HEALTH_OK="false"
  MODELS_OK="false"

  if [[ ! "$HEALTH_CODE" =~ ^[0-9]{3}$ ]] || [[ "$HEALTH_CODE" == "000" ]]; then
    add_alert "WARN" "health_unreachable" "health request failed (curl_rc=$HEALTH_RC url=$HEALTH_URL)"
  elif [[ "$HEALTH_CODE" == "200" ]]; then
    if [[ "$HEALTH_BODY_VALID" -ne 1 ]]; then
      add_alert "FAIL" "health_body_invalid" "health HTTP 200 but body status missing/unparsable"
    else
      case "$HEALTH_STATUS" in
        ok|draining|degraded)
          HEALTH_OK="true"
          ;;
        *)
          add_alert "FAIL" "health_status_invalid" "health HTTP 200 but status=$HEALTH_STATUS not in ok|draining|degraded"
          ;;
      esac
    fi
  elif [[ "$HEALTH_CODE" -ge 500 && "$HEALTH_CODE" -le 599 ]]; then
    add_alert "FAIL" "health_http_5xx" "health HTTP $HEALTH_CODE"
  else
    add_alert "WARN" "health_http_unexpected" "health HTTP $HEALTH_CODE (expected 200)"
  fi

  if [[ ! "$MODELS_CODE" =~ ^[0-9]{3}$ ]] || [[ "$MODELS_CODE" == "000" ]]; then
    add_alert "WARN" "models_unreachable" "models request failed (curl_rc=$MODELS_RC url=$MODELS_URL)"
  elif [[ "$MODELS_CODE" == "401" ]]; then
    MODELS_OK="true"
  elif [[ "$MODELS_CODE" =~ ^2[0-9][0-9]$ ]]; then
    add_alert "FAIL" "models_auth_bypass" "unauthenticated /v1/models returned HTTP $MODELS_CODE (expected 401)"
  else
    add_alert "WARN" "models_unexpected" "models HTTP $MODELS_CODE (expected 401)"
  fi

  local alerts_joined=""
  if [[ "${#ALERT_JSONS[@]}" -gt 0 ]]; then
    alerts_joined="$(IFS=,; printf '%s' "${ALERT_JSONS[*]}")"
  fi
  local host_s target_s health_url_s models_url_s
  host_s="$(safe_host "$PROBE_HOST_LABEL")"
  target_s="$(sanitize "$TARGET_BASE")"
  health_url_s="$(sanitize "$HEALTH_URL")"
  models_url_s="$(sanitize "$MODELS_URL")"
  LINE_JSON="$(printf '{"v":1,"ts":%s,"iso":"%s","host":"%s","target":"%s","level":"%s","health":{"url":"%s","code":%s,"status":"%s","ms":%s,"ok":%s},"models":{"url":"%s","code":%s,"ms":%s,"ok":%s},"alerts":[%s]}' \
    "$NOW_EPOCH" "$NOW_ISO" "$host_s" "$target_s" "$LEVEL" \
    "$health_url_s" "$((10#${HEALTH_CODE:-0}))" "$HEALTH_STATUS" "$HEALTH_MS" "$HEALTH_OK" \
    "$models_url_s" "$((10#${MODELS_CODE:-0}))" "$MODELS_MS" "$MODELS_OK" "$alerts_joined")"
}

# Append one line with truncate rollback to the previous size if the write fails.
append_probe_line() {
  local day="$1" line="$2"
  local path="$PROBE_STATE_DIR/$day.jsonl"
  local old_size new_size tmp_path
  mkdir -p "$PROBE_STATE_DIR"
  chmod 700 "$PROBE_STATE_DIR" 2>/dev/null || true
  old_size="$(stat -c %s "$path" 2>/dev/null || echo 0)"
  if ! printf '%s\n' "$line" >> "$path"; then
    rollback_append "$path" "$old_size"
    return 1
  fi
  new_size="$(stat -c %s "$path" 2>/dev/null || echo 0)"
  tmp_path="${#line}"
  if [[ "$new_size" -le "$old_size" ]] || [[ "$new_size" -lt "$((old_size + tmp_path))" ]]; then
    rollback_append "$path" "$old_size"
    return 1
  fi
  return 0
}

rollback_append() {
  local path="$1" old_size="$2"
  if command -v truncate >/dev/null 2>&1; then
    truncate -s "$old_size" "$path" 2>/dev/null || true
  else
    if head -c "$old_size" "$path" > "$path.rollback" 2>/dev/null; then
      mv -f "$path.rollback" "$path" 2>/dev/null || true
    fi
  fi
}

# Delete only our own old YYYYMMDD.jsonl files (age or size cap). Never touches foreign files.
enforce_probe_retention() {
  local now_epoch="$1"
  local cutoff_day today_day f base size total tmp_old
  today_day="$(date -u -d "@$now_epoch" +%Y%m%d 2>/dev/null || echo "")"
  cutoff_day="$(date -u -d "@$((now_epoch - (PROBE_KEEP_DAYS - 1) * 86400))" +%Y%m%d 2>/dev/null || echo "")"
  [[ -d "$PROBE_STATE_DIR" ]] || return 0
  local own=()
  for f in "$PROBE_STATE_DIR"/*.jsonl; do
    [[ -e "$f" ]] || continue
    base="${f##*/}"
    [[ "$base" =~ ^[0-9]{8}\.jsonl$ ]] || continue
    if [[ -n "$cutoff_day" ]] && [[ "$base" < "$cutoff_day.jsonl" ]] && [[ "$base" != "$today_day.jsonl" ]]; then
      rm -f -- "$f"
      continue
    fi
    own+=("$f")
  done
  [[ "${#own[@]}" -gt 0 ]] || return 0
  total=0
  for f in "${own[@]}"; do
    size="$(stat -c %s "$f" 2>/dev/null || echo 0)"
    total=$((total + size))
  done
  # own[] was expanded in lexical (chronological) order; delete oldest first until under cap, keep today's file.
  for f in "${own[@]}"; do
    if [[ "$total" -le "$PROBE_MAX_BYTES" ]]; then
      break
    fi
    base="${f##*/}"
    if [[ "$base" == "${today_day}.jsonl" ]]; then
      continue
    fi
    size="$(stat -c %s "$f" 2>/dev/null || echo 0)"
    if rm -f -- "$f" 2>/dev/null; then
      total=$((total - size))
    fi
  done
  return 0
}

print_summary() {
  local prefix="$1" alerts_txt="none"
  if [[ "${#ALERT_NAMES[@]}" -gt 0 ]]; then
    alerts_txt="$(IFS=,; printf '%s' "${ALERT_NAMES[*]}")"
  fi
  printf '%s %s health=%s/%s models=%s alerts=%s\n' \
    "$prefix" "$LEVEL" "$HEALTH_CODE" "${HEALTH_STATUS:-none}" "$MODELS_CODE" "$alerts_txt"
}

run_cycle() {
  local do_write="$1"
  local day
  now_setup
  if [[ -n "$PROBE_FIXTURE_DIR" ]]; then
    fetch_health_fixture
    fetch_models_fixture
  else
    fetch_health_live
    fetch_models_live
  fi
  evaluate_cycle
  if [[ "$do_write" -eq 1 ]]; then
    day="${NOW_ISO:0:10}"
    day="${day//-/}"
    if ! append_probe_line "$day" "$LINE_JSON"; then
      print_summary "PROBE"
      printf 'PROBE FAIL state_write_failed path=%s/%s.jsonl\n' "$PROBE_STATE_DIR" "$day"
      LEVEL="FAIL"
      CYCLE_RC=2
      return 0
    fi
    enforce_probe_retention "$NOW_EPOCH"
  fi
  if [[ "$do_write" -eq 1 ]]; then
    print_summary "PROBE"
  else
    print_summary "PROBE CHECK"
  fi
  return 0
}

run_self_test() {
  local tmp
  tmp="$(mktemp -d)" || { echo "PROBE FAIL mktemp failed"; return 2; }
  SELFTEST_TMP="$tmp"
  trap 'rm -rf "$SELFTEST_TMP" 2>/dev/null || true' EXIT

  local total=0 pass=0 failed=0
  local saved_fixture="$PROBE_FIXTURE_DIR" saved_state="$PROBE_STATE_DIR" saved_now="$PROBE_NOW"
  local saved_keep="$PROBE_KEEP_DAYS" saved_max="$PROBE_MAX_BYTES"

  check() {
    local name="$1" cond="$2" detail="${3:-}"
    total=$((total + 1))
    if [[ "$cond" == "1" ]]; then
      pass=$((pass + 1))
      printf 'SELF-TEST PASS %s\n' "$name"
    else
      failed=$((failed + 1))
      printf 'SELF-TEST FAIL %s %s\n' "$name" "$detail"
    fi
  }

  mk_fixture() {
    local dir="$1" hcode="$2" hbody="$3" mcode="$4"
    mkdir -p "$dir"
    printf '%s' "$hcode" > "$dir/health.code"
    printf '%s' "$hbody" > "$dir/health.body"
    printf '%s' "$mcode" > "$dir/models.code"
    printf '0.001' > "$dir/health.time"
    printf '0.001' > "$dir/models.time"
  }

  TEST_NOW="$(date -u -d '2026-12-24T13:00:00Z' +%s)"
  PROBE_NOW="$TEST_NOW"
  PROBE_KEEP_DAYS=14
  PROBE_MAX_BYTES=20971520
  PROBE_HOST_LABEL="spark4-test"

  # 1) PASS: health 200 ok + models 401
  mk_fixture "$tmp/fx_pass" "200" '{"status": "ok"}' "401"
  PROBE_FIXTURE_DIR="$tmp/fx_pass"; PROBE_STATE_DIR="$tmp/state_pass"
  run_cycle 1 >/dev/null
  local state_pass_line=""
  [[ -f "$tmp/state_pass/20261224.jsonl" ]] && state_pass_line="$(tail -n 1 "$tmp/state_pass/20261224.jsonl")"
  check "pass_ok" "$([[ "$LEVEL" == "PASS" && "$CYCLE_RC" -eq 0 ]] && echo 1 || echo 0)" "level=$LEVEL rc=$CYCLE_RC"
  check "pass_json_line" "$([[ "$state_pass_line" == *'"level":"PASS"'* && "$state_pass_line" == *'"code":401'* ]] && echo 1 || echo 0)" "$state_pass_line"
  local state_pass_snapshot="$(cat "$tmp/state_pass/20261224.jsonl")"

  # 2) PASS: draining / degraded accepted
  mk_fixture "$tmp/fx_drain" "200" '{"status": "draining"}' "401"
  PROBE_FIXTURE_DIR="$tmp/fx_drain"; PROBE_STATE_DIR="$tmp/state_drain"
  run_cycle 1 >/dev/null
  check "draining_accepted" "$([[ "$LEVEL" == "PASS" && "$CYCLE_RC" -eq 0 ]] && echo 1 || echo 0)" "level=$LEVEL"
  mk_fixture "$tmp/fx_degraded" "200" '{"status": "degraded"}' "401"
  PROBE_FIXTURE_DIR="$tmp/fx_degraded"; PROBE_STATE_DIR="$tmp/state_degraded"
  run_cycle 1 >/dev/null
  check "degraded_accepted" "$([[ "$LEVEL" == "PASS" && "$CYCLE_RC" -eq 0 ]] && echo 1 || echo 0)" "level=$LEVEL"

  # 3) WARN: unreachable / timeout (code 000)
  mk_fixture "$tmp/fx_down" "000" '' "000"
  PROBE_FIXTURE_DIR="$tmp/fx_down"; PROBE_STATE_DIR="$tmp/state_down"
  run_cycle 1 >/dev/null
  check "unreachable_warn" "$([[ "$LEVEL" == "WARN" && "$CYCLE_RC" -eq 1 ]] && echo 1 || echo 0)" "level=$LEVEL rc=$CYCLE_RC"
  check "unreachable_recorded" "$([[ -f "$tmp/state_down/20261224.jsonl" ]] && echo 1 || echo 0)"

  # 4) WARN: wrong HTTP (404 health / 500 models)
  mk_fixture "$tmp/fx_404" "404" 'not found' "401"
  PROBE_FIXTURE_DIR="$tmp/fx_404"; PROBE_STATE_DIR="$tmp/state_404"
  run_cycle 1 >/dev/null
  check "health_404_warn" "$([[ "$LEVEL" == "WARN" && "$CYCLE_RC" -eq 1 ]] && echo 1 || echo 0)" "level=$LEVEL"
  mk_fixture "$tmp/fx_m500" "200" '{"status": "ok"}' "500"
  PROBE_FIXTURE_DIR="$tmp/fx_m500"; PROBE_STATE_DIR="$tmp/state_m500"
  run_cycle 1 >/dev/null
  check "models_500_warn" "$([[ "$LEVEL" == "WARN" && "$CYCLE_RC" -eq 1 ]] && echo 1 || echo 0)" "level=$LEVEL"

  # 5) FAIL: models 2xx (auth bypass)
  mk_fixture "$tmp/fx_bypass" "200" '{"status": "ok"}' "200"
  PROBE_FIXTURE_DIR="$tmp/fx_bypass"; PROBE_STATE_DIR="$tmp/state_bypass"
  run_cycle 1 >/dev/null
  local bypass_line="$(tail -n 1 "$tmp/state_bypass/20261224.jsonl" 2>/dev/null || true)"
  check "models_2xx_fail" "$([[ "$LEVEL" == "FAIL" && "$CYCLE_RC" -eq 2 && "$bypass_line" == *models_auth_bypass* ]] && echo 1 || echo 0)" "level=$LEVEL rc=$CYCLE_RC"

  # 6) FAIL: health 200 invalid status, health 5xx
  mk_fixture "$tmp/fx_status" "200" '{"status": "weird"}' "401"
  PROBE_FIXTURE_DIR="$tmp/fx_status"; PROBE_STATE_DIR="$tmp/state_status"
  run_cycle 1 >/dev/null
  local status_line="$(tail -n 1 "$tmp/state_status/20261224.jsonl" 2>/dev/null || true)"
  check "health_status_invalid_fail" "$([[ "$LEVEL" == "FAIL" && "$CYCLE_RC" -eq 2 && "$status_line" == *health_status_invalid* ]] && echo 1 || echo 0)" "level=$LEVEL"
  mk_fixture "$tmp/fx_h500" "503" '' "401"
  PROBE_FIXTURE_DIR="$tmp/fx_h500"; PROBE_STATE_DIR="$tmp/state_h500"
  run_cycle 1 >/dev/null
  check "health_5xx_fail" "$([[ "$LEVEL" == "FAIL" && "$CYCLE_RC" -eq 2 ]] && echo 1 || echo 0)" "level=$LEVEL"

  # 7) --check mode writes nothing
  mk_fixture "$tmp/fx_check" "200" '{"status": "ok"}' "401"
  PROBE_FIXTURE_DIR="$tmp/fx_check"; PROBE_STATE_DIR="$tmp/state_check"
  run_cycle 0 >/dev/null
  check "check_mode_readonly" "$([[ "$LEVEL" == "PASS" && ! -e "$tmp/state_check" ]] && echo 1 || echo 0)" "exists=$([[ -e "$tmp/state_check" ]] && echo yes || echo no)"

  # 8) retention: prune old own file only, keep foreign and today's
  mk_fixture "$tmp/fx_ret" "200" '{"status": "ok"}' "401"
  mkdir -p "$tmp/state_ret"
  printf 'old\n' > "$tmp/state_ret/20200101.jsonl"
  printf 'keep\n' > "$tmp/state_ret/keep.txt"
  printf 'keep\n' > "$tmp/state_ret/notes.jsonl"
  PROBE_FIXTURE_DIR="$tmp/fx_ret"; PROBE_STATE_DIR="$tmp/state_ret"; PROBE_KEEP_DAYS=1
  run_cycle 1 >/dev/null
  check "retention_only_own_old" "$([[ ! -e "$tmp/state_ret/20200101.jsonl" && -e "$tmp/state_ret/keep.txt" && -e "$tmp/state_ret/notes.jsonl" && -e "$tmp/state_ret/20261224.jsonl" ]] && echo 1 || echo 0)" "$(ls "$tmp/state_ret" | tr '\n' ',')"
  PROBE_KEEP_DAYS=14

  # 9) no key usage or leakage in probe files
  check "no_key_material" "$([[ "$state_pass_snapshot" != *"Bearer"* && "$state_pass_snapshot" != *"api-key"* && "$state_pass_snapshot" != *"Authorization"* ]] && echo 1 || echo 0)"

  # 10) multiple appends keep prior lines (same day file)
  PROBE_FIXTURE_DIR="$tmp/fx_pass"; PROBE_STATE_DIR="$tmp/state_pass"
  run_cycle 1 >/dev/null
  local count_lines
  count_lines="$(wc -l < "$tmp/state_pass/20261224.jsonl" 2>/dev/null || echo 0)"
  check "append_keeps_history" "$([[ "$count_lines" -eq 2 ]] && echo 1 || echo 0)" "lines=$count_lines"

  PROBE_FIXTURE_DIR="$saved_fixture"; PROBE_STATE_DIR="$saved_state"; PROBE_NOW="$saved_now"
  PROBE_KEEP_DAYS="$saved_keep"; PROBE_MAX_BYTES="$saved_max"
  rm -rf "$tmp" 2>/dev/null || true
  trap - EXIT
  if [[ "$failed" -eq 0 ]]; then
    printf 'SELF-TEST PASS %s/%s checks\n' "$pass" "$total"
    return 0
  fi
  printf 'SELF-TEST FAIL %s/%s checks\n' "$((total - failed))" "$total"
  return 2
}

MODE="once"
for arg in "$@"; do
  case "$arg" in
    --once) MODE="once" ;;
    --check) MODE="check" ;;
    --self-test) MODE="self-test" ;;
    -h|--help) usage; exit 0 ;;
    *) printf 'PROBE FAIL unknown argument: %s\n' "$arg"; exit 2 ;;
  esac
done

if [[ "$MODE" == "self-test" ]]; then
  set +e
  run_self_test
  rc=$?
  set -e
  exit "$rc"
fi

LOCKDIR=""
if [[ "$MODE" == "once" ]]; then
  mkdir -p "$PROBE_STATE_DIR"
  if command -v flock >/dev/null 2>&1; then
    exec 9>"$PROBE_STATE_DIR/probe.lock"
    if ! flock -n 9; then
      printf 'PROBE WARN busy-skip (lock held: %s/probe.lock)\n' "$PROBE_STATE_DIR"
      exit 0
    fi
  else
    LOCKDIR="$PROBE_STATE_DIR/.probe.lockdir"
    if ! mkdir "$LOCKDIR" 2>/dev/null; then
      printf 'PROBE WARN busy-skip (lockdir held: %s)\n' "$LOCKDIR"
      exit 0
    fi
    trap 'rmdir "$LOCKDIR" 2>/dev/null || true' EXIT
  fi
  run_cycle 1
else
  run_cycle 0
fi
exit "$CYCLE_RC"
