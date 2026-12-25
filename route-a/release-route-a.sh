#!/usr/bin/env bash
# -----------------------------------------------------------------------------
# release-route-a.sh — single release gate/installer for the route-a stack.
#
# Default mode is --dry-run (zero writes). Only --apply changes files/services.
# Every blocking preflight failure prints PREFLIGHT FAIL, emits a machine
# readable JSON summary, writes nothing and exits non-zero.
#
# Usage:
#   ./release-route-a.sh [--dry-run] [--payload DIR] [--engine-only]
#   ./release-route-a.sh --apply [--yes] [--no-restart] [--engine-only] [--payload DIR]
#   ./release-route-a.sh --self-test
#
# Options:
#   --dry-run      Read-only preflight + JSON summary (default). Never writes.
#   --apply        Backup, install, switch and verify; needs --yes when non-interactive.
#   --yes          Skip the interactive confirmation prompt for --apply.
#   --no-restart   Install route-a files/units and distribute engine, update manifest,
#                  but do not stop/start the service, enable timers or install rank3 probe.
#   --engine-only  Only back up/distribute/verify the engine and update manifests.
#   --payload DIR  Release payload directory (default /root/upgrade-1214/route-a/release)
#                  containing route-a/, engine/ and gate-logs/.
#   --self-test    Run local fixture tests with mock ssh/docker/systemctl/curl (no prod writes).
#
# Output: PASS/WARN/FAIL with exit codes 0/1/2; PREFLIGHT PASS|FAIL and one JSON line
# prefixed RELEASE_JSON. API key values are never printed or stored in logs/manifests.
# -----------------------------------------------------------------------------
set -euo pipefail

readonly EXIT_PASS=0
readonly EXIT_WARN=1
readonly EXIT_FAIL=2

readonly SCRIPT_PATH="$(readlink -f "${BASH_SOURCE[0]}" 2>/dev/null || printf '%s' "${BASH_SOURCE[0]}")"
readonly SCRIPT_DIR="$(cd -- "$(dirname -- "$SCRIPT_PATH")" && pwd -P)"

# Production paths; environment overrides exist only for isolated fixture/self-tests.
BASE_DIR="${RELEASE_BASE_DIR:-/root/route-a-1214}"
ETC_SYSTEMD_DIR="${RELEASE_ETC_SYSTEMD_DIR:-/etc/systemd/system}"
OLD_DEPLOY_BASE="${RELEASE_OLD_DEPLOY_BASE:-/root/dsv41-1214}"
RUN_KEY_DIR="${RELEASE_RUN_KEY_DIR:-/run/dsv41-flash}"
RUN_KEY_FILE="${RELEASE_RUN_KEY_FILE:-$RUN_KEY_DIR/api-key}"
PAYLOAD_DIR="${RELEASE_PAYLOAD_DIR:-/root/upgrade-1214/route-a/release}"

SSH_BIN="${RELEASE_SSH_BIN:-ssh}"
SYSTEMCTL_BIN="${RELEASE_SYSTEMCTL_BIN:-systemctl}"
DOCKER_BIN="${RELEASE_DOCKER_BIN:-docker}"
CURL_BIN="${RELEASE_CURL_BIN:-curl}"

readonly ROUTE_A_ITEMS=(release-route-a.sh start.sh stop.sh rollback.sh start-switchless.sh README.md scripts systemd ops tools docs archive)
readonly ROUTE_A_REQUIRED_FILES=(
  release-route-a.sh start.sh stop.sh rollback.sh start-switchless.sh README.md
  scripts/local.sh scripts/config.sh scripts/drift-check.sh
  scripts/ops-alert.sh scripts/ops-health.sh
  ops/dsv41-api-whitelist.sh ops/dsv41-host-whitelist.sh
  tools/gen-api-docs.js tools/docs-check.sh
  docs/api-reference.md docs/openapi.json
  systemd/dsv41-route-a.service
  systemd/dsv41-flash-uncensored.rollback-env.conf
)
readonly ENGINE_ARTIFACTS=(
  "native/bin/tensorfold-native"
  "bin/tf-dsv41-lanes"
  "lib/libtfgrammar.so"
)
readonly ENGINE_FACT_KEYS=(ENGINE_native ENGINE_lanes ENGINE_grammar)

readonly REQUIRED_TIMERS=(
  dsv41-route-a-recovery.timer
  dsv41-route-a-readiness.timer
  dsv41-route-a-observer.timer
  dsv41-route-a-drift.timer
  dsv41-cost-sampler.timer
  dsv41-prompt-cache-history.timer
  dsv41-storage-inventory.timer
)
readonly REQUIRED_CLUSTER_UNITS=(
  dsv41-route-a-recovery.service
  dsv41-route-a-recovery.timer
  dsv41-route-a-failure.service
  dsv41-route-a-readiness.service
  dsv41-route-a-readiness.timer
  dsv41-route-a-observer.service
  dsv41-route-a-observer.timer
  dsv41-route-a-drift.service
  dsv41-route-a-drift.timer
  dsv41-cost-sampler.service
  dsv41-cost-sampler.timer
  dsv41-prompt-cache-history.service
  dsv41-prompt-cache-history.timer
  dsv41-storage-inventory.service
  dsv41-storage-inventory.timer
)
readonly REQUIRED_RANK3_UNITS=(dsv41-route-a-probe.service dsv41-route-a-probe.timer)
readonly REQUIRED_OPS_UNITS=(
  dsv41-ops-failure.service
  dsv41-ops-health.service
  dsv41-ops-health.timer
  dsv41-api-whitelist.service
  dsv41-host-whitelist.service
)
readonly AUX_TIMERS=(dsv41-ops-health.timer)
readonly WHITELIST_UNITS=(dsv41-api-whitelist.service dsv41-host-whitelist.service)

readonly DISK_HEADROOM_PERCENT=10
readonly DISK_HEADROOM_FLOOR_GIB=5
# Catch real fatal/panic log lines, including engine lines without a colon such as
# "dsv41 prompt disk: fatal channel error (...)" and counts lines with "fatal N" (N>0).
# Exclude only the normal startup counts "fatal 0" and warning wording "non-fatal"/"not fatal".
readonly FATAL_LOG_GREP_RE='(^|[^[:alnum:]_-])(fatal([^[:alnum:]_-]|$)|panic:)'
readonly FATAL_LOG_EXCLUDE_RE='prompt disk counts.*fatal 0([^0-9]|$)|non-fatal|not fatal'
readonly DEFAULT_GATE_MAX_AGE_HOURS=24
readonly DEFAULT_READY_TIMEOUT=240
readonly DEFAULT_ROLLBACK_TIMEOUT=180
readonly DEFAULT_POLL_SECONDS=5
readonly DEFAULT_MIN_AVAILABLE_MIB=20480

DRY_REQUESTED=0
APPLY_REQUESTED=0
ASSUME_YES=0
NO_RESTART=0
ENGINE_ONLY=0
SELF_TEST=0
DRY_RUN=1

RELEASE_TS=""
RELEASE_DIR=""
BACKUP_DIR=""
LOG_FILE=""
OPERATOR=""
HOSTNAME_SHORT=""
STARTED_AT_UTC=""
FINISHED_AT_UTC=""
PREFLIGHT_RESULT="PASS"
FINAL_STATUS="PASS"
PYTHON_BIN=""
MODIFIED=0
PREVIOUS_RECOVERY_TIMER_ENABLED=0
PREVIOUS_RECOVERY_TIMER_ACTIVE=0
RANK3_PROBE_STATUS="skipped"
SNAPSHOT_ENGINE_VERSION=""
SNAPSHOT_ENGINE_VERSION_SOURCE=""
SNAPSHOT_ENGINE_VERSION_STATUS="missing"
TIMERS_ENABLED=()
FINAL_ERRORS=()

declare -A CFG=()
declare -A NODE_FACT=()
declare -A PAYLOAD_ENGINE_HASH=()
declare -A CURRENT_ENGINE_HASH=()
declare -A CURRENT_ENGINE_MANIFEST=()
declare -A ENGRAM_SIZES=()
declare -A ENGRAM_HEADERS=()
declare -A MODEL_FACTS=()
declare -A SEEN_JSON_PATHS=()

CHECK_IDS=()
CHECK_NODES=()
CHECK_STATUS=()
CHECK_DETAILS=()
CHECK_LINES=()
COUNT_PASS=0
COUNT_WARN=0
COUNT_FAIL=0

# Print the header comment block as usage text.
usage() {
  awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0"
}

# Parse command line flags into global mode variables.
# Args: "$@" — CLI flags.
parse_args() {
  while (( $# > 0 )); do
    case "$1" in
      --dry-run) DRY_REQUESTED=1; shift ;;
      --apply) APPLY_REQUESTED=1; shift ;;
      --yes|-y) ASSUME_YES=1; shift ;;
      --no-restart) NO_RESTART=1; shift ;;
      --engine-only) ENGINE_ONLY=1; shift ;;
      --payload)
        [[ $# -ge 2 && -n "$2" ]] || { printf 'release-route-a.sh: --payload needs a directory\n' >&2; exit "$EXIT_FAIL"; }
        PAYLOAD_DIR="$2"
        shift 2
        ;;
      --self-test) SELF_TEST=1; shift ;;
      -h|--help) usage; exit "$EXIT_PASS" ;;
      *)
        printf 'release-route-a.sh: unknown argument: %s\n' "$1" >&2
        exit "$EXIT_FAIL"
        ;;
    esac
  done
  if (( SELF_TEST == 1 )); then
    if (( DRY_REQUESTED || APPLY_REQUESTED || NO_RESTART || ENGINE_ONLY )); then
      printf 'release-route-a.sh: --self-test cannot be combined with release flags\n' >&2
      exit "$EXIT_FAIL"
    fi
    return 0
  fi
  if (( APPLY_REQUESTED && DRY_REQUESTED )); then
    printf 'release-route-a.sh: --dry-run and --apply are mutually exclusive\n' >&2
    exit "$EXIT_FAIL"
  fi
  if (( APPLY_REQUESTED )); then DRY_RUN=0; else DRY_RUN=1; fi
}

# Print a line to stdout and append it to the apply log when logging is active.
# Args: message.
say() {
  local line="$*"
  printf '%s\n' "$line"
  if [[ -n "$LOG_FILE" ]]; then
    printf '%s\n' "$line" >> "$LOG_FILE"
  fi
}

# Collapse control characters and truncate a diagnostic text for one-line logs/JSON.
# Args: $1 — raw text.
sanitize_detail() {
  local text="${1-}"
  text="$(printf '%s' "$text" | tr '\r\n\t' '   ' | tr -d '\000-\010\013\014\016-\037' | cut -c1-700)"
  printf '%s' "$text"
}

# Escape a string for JSON output (double-quoted).
# Args: $1 — raw text.
json_escape() {
  local value="${1-}"
  value="${value//\\/\\\\}"
  value="${value//\"/\\\"}"
  value="${value//$'\n'/\\n}"
  value="${value//$'\r'/\\r}"
  value="${value//$'\t'/\\t}"
  printf '"%s"' "$value"
}

# Record one preflight/apply check result.
# Args: $1 — check id; $2 — node/label; $3 — PASS|WARN|FAIL; $4 — detail.
record_check() {
  local id="${1:?check id required}"
  local node="${2:-}"
  local status="${3:?status required}"
  local detail
  local line

  detail="$(sanitize_detail "${4:-}")"
  case "$status" in
    PASS) COUNT_PASS=$((COUNT_PASS + 1)) ;;
    WARN) COUNT_WARN=$((COUNT_WARN + 1)) ;;
    FAIL) COUNT_FAIL=$((COUNT_FAIL + 1)) ;;
    *) printf 'release-route-a.sh: invalid check status: %s\n' "$status" >&2; exit "$EXIT_FAIL" ;;
  esac
  CHECK_IDS+=("$id")
  CHECK_NODES+=("$node")
  CHECK_STATUS+=("$status")
  CHECK_DETAILS+=("$detail")
  line="$(printf '[%s] %s%s: %s' "$status" "${node:+$node }" "$id" "${detail}")"
  CHECK_LINES+=("$line")
  say "$line"
}

add_pass() { record_check "${1:?id}" "${2:-}" PASS "${3:-}"; }
add_warn() { record_check "${1:?id}" "${2:-}" WARN "${3:-}"; }
add_fail() { record_check "${1:?id}" "${2:-}" FAIL "${3:-}"; }

# Emit the machine-readable one-line JSON summary.
# Args: $1 — overall status PASS|WARN|FAIL.
emit_json() {
  local status="${1:?status required}"
  local i key index rel hash
  local -a engine_entries=()
  local -a unit_entries=()
  local -a timer_entries=()

  printf 'RELEASE_JSON {'
  printf '"schema":"route-a-release-summary/v1",'
  printf '"status":%s,' "$(json_escape "$status")"
  printf '"preflight":%s,' "$(json_escape "$PREFLIGHT_RESULT")"
  printf '"mode":%s,' "$(json_escape "$(release_mode)")"
  printf '"dry_run":%s,' "$([[ "$DRY_RUN" == 1 ]] && echo true || echo false)"
  printf '"engine_only":%s,' "$([[ "$ENGINE_ONLY" == 1 ]] && echo true || echo false)"
  printf '"no_restart":%s,' "$([[ "$NO_RESTART" == 1 ]] && echo true || echo false)"
  printf '"release_id":%s,' "$(json_escape "$RELEASE_TS")"
  printf '"payload":%s,' "$(json_escape "$PAYLOAD_DIR")"
  printf '"route_a_base":%s,' "$(json_escape "$BASE_DIR")"
  printf '"started_at":%s,' "$(json_escape "$STARTED_AT_UTC")"
  printf '"finished_at":%s,' "$(json_escape "$FINISHED_AT_UTC")"
  printf '"operator":%s,' "$(json_escape "$OPERATOR")"
  printf '"hostname":%s,' "$(json_escape "$HOSTNAME_SHORT")"
  printf '"counts":{"pass":%d,"warn":%d,"fail":%d},' "$COUNT_PASS" "$COUNT_WARN" "$COUNT_FAIL"
  printf '"local_settings":{"PROMPT_DISK_GIB":%s,"PROMPT_DISK_TAG":%s,"PROMPT_CACHE_GIB":%s,"THINKING_BUDGET":%s},' \
    "$(json_escape "${CFG[PROMPT_DISK_GIB]:-}")" "$(json_escape "${CFG[PROMPT_DISK_TAG]:-}")" \
    "$(json_escape "${CFG[PROMPT_CACHE_GIB]:-}")" "$(json_escape "${CFG[THINKING_BUDGET]:-}")"
  printf '"engine_key_artifacts":{'
  for index in "${!ENGINE_ARTIFACTS[@]}"; do
    rel="${ENGINE_ARTIFACTS[$index]}"
    hash="${PAYLOAD_ENGINE_HASH[$rel]:-}"
    [[ -z "$hash" ]] || engine_entries+=("$(printf '%s:%s' "$(json_escape "$rel")" "$(json_escape "$hash")")")
  done
  local first=1
  for key in "${engine_entries[@]}"; do
    (( first )) || printf ','
    first=0
    printf '%s' "$key"
  done
  printf '},'
  printf '"engine_manifest_sha256":%s,' "$(json_escape "${PAYLOAD_ENGINE_MANIFEST_SHA256:-}")"
  printf '"engine_file_count":%s,' "${PAYLOAD_ENGINE_FILE_COUNT:-0}"
  printf '"gate":{"source":%s,"age_seconds":%s,"max_age_hours":%s,"ok":%s},' \
    "$(json_escape "${GATE_SOURCE:-}")" "${GATE_AGE_SECONDS:-0}" "${GATE_MAX_AGE_HOURS:-$DEFAULT_GATE_MAX_AGE_HOURS}" \
    "$([[ "${GATE_OK:-0}" == 1 ]] && echo true || echo false)"
  printf '"backup_dir":%s,' "$(json_escape "$BACKUP_DIR")"
  printf '"deploy_manifest":%s,' "$(json_escape "${DEPLOY_MANIFEST_PATH:-}")"
  printf '"manifest_json":%s,' "$(json_escape "${MANIFEST_JSON_PATH:-}")"
  printf '"log_file":%s,' "$(json_escape "$LOG_FILE")"
  for i in "${TIMERS_ENABLED[@]}"; do timer_entries+=("$(json_escape "$i")"); done
  printf '"timers_enabled":['
  first=1
  for key in "${timer_entries[@]}"; do
    (( first )) || printf ','
    first=0
    printf '%s' "$key"
  done
  printf '],'
  printf '"rank3_probe":{"status":%s,"host":%s,"unit":"dsv41-route-a-probe.timer"},' "$(json_escape "$RANK3_PROBE_STATUS")" "$(json_escape "${CFG[WORKER3]:-}")"
  printf '"checks":['
  first=1
  for i in "${!CHECK_IDS[@]}"; do
    (( first )) || printf ','
    first=0
    printf '{"id":%s,"node":%s,"status":%s,"detail":%s}' \
      "$(json_escape "${CHECK_IDS[$i]}")" "$(json_escape "${CHECK_NODES[$i]}")" \
      "$(json_escape "${CHECK_STATUS[$i]}")" "$(json_escape "${CHECK_DETAILS[$i]}")"
  done
  printf '],"errors":['
  first=1
  for i in "${FINAL_ERRORS[@]}"; do
    (( first )) || printf ','
    first=0
    printf '%s' "$(json_escape "$i")"
  done
  printf ']}\n'
}

# Current mode name for JSON/queue output.
release_mode() {
  if (( ENGINE_ONLY == 1 )); then printf 'engine-only'
  elif (( APPLY_REQUESTED == 0 )); then printf 'dry-run'
  elif (( NO_RESTART == 1 )); then printf 'no-restart'
  else printf 'apply'
  fi
}

# Detect a working Python 3 interpreter (python3 first, python fallback for fixtures).
detect_python() {
  if command -v python3 >/dev/null 2>&1 && python3 -c 'import sys' >/dev/null 2>&1; then
    PYTHON_BIN="python3"
  elif command -v python >/dev/null 2>&1 && python -c 'import sys' >/dev/null 2>&1; then
    PYTHON_BIN="python"
  else
    PYTHON_BIN=""
  fi
}

# ---------------------------------------------------------------------------
# Payload configuration and gates
# ---------------------------------------------------------------------------

# Source the payload config.sh/local.sh in an isolated shell and capture settings.
evaluate_payload_config() {
  local route_a="$1"
  local raw line key value
  local -a keys=(
    WORKER WORKER2 WORKER3 ENGINE_BIN_DIR ENGRAM_HOST_DIR WORKER_ENGRAM_DIR
    PROMPT_DISK_HOST_DIR PROMPT_DISK_DIR PROMPT_DISK_GIB PROMPT_DISK_TAG
    HF_CACHE DATA_DIR KIT_SUB DATA_SUB PORT POOL PARALLEL SERVED_NAME
    CONTAINER_NAME IMAGE MODEL_ID MODEL_REVISION KIT_REF PROMPT_CACHE_GIB THINKING_BUDGET
  )
  local -a missing=()

  if ! raw="$(env -i PATH="$PATH" HOME="${HOME:-/root}" LC_ALL=C bash --noprofile --norc -c '
    set -e
    source "$1/scripts/config.sh" >/dev/null 2>&1 || exit 1
    shift
    for key in "$@"; do printf "%s=%s\n" "$key" "${!key-}"; done
  ' _ "$route_a" "${keys[@]}" 2>&1)"; then
    add_fail payload_config "" "config.sh/local.sh failed to load: ${raw}"
    return 0
  fi
  while IFS='=' read -r key value; do
    [[ -n "$key" ]] || continue
    CFG["$key"]="$value"
  done <<<"$raw"

  for key in WORKER WORKER2 WORKER3 ENGINE_BIN_DIR ENGRAM_HOST_DIR WORKER_ENGRAM_DIR \
    PROMPT_DISK_HOST_DIR PROMPT_DISK_DIR PROMPT_DISK_GIB PROMPT_DISK_TAG HF_CACHE \
    DATA_DIR KIT_SUB CONTAINER_NAME PORT POOL PARALLEL SERVED_NAME; do
    [[ -n "${CFG[$key]:-}" ]] || missing+=("$key")
  done
  if (( ${#missing[@]} > 0 )); then
    add_fail payload_config "" "missing config/local settings: ${missing[*]}"
    return 0
  fi
  if [[ ! "${CFG[PROMPT_DISK_GIB]}" =~ ^[1-9][0-9]*$ ]]; then
    add_fail payload_config "" "PROMPT_DISK_GIB must be a positive integer, got '${CFG[PROMPT_DISK_GIB]}'"
    return 0
  fi
  if [[ ! "${CFG[POOL]:-}" =~ ^[1-9][0-9]*$ || ! "${CFG[PARALLEL]:-}" =~ ^[1-9][0-9]*$ ]]; then
    add_fail payload_config "" "POOL/PARALLEL must be positive integers (got '${CFG[POOL]:-}'/'${CFG[PARALLEL]:-}')"
    return 0
  fi
  add_pass payload_config "" "TAG=${CFG[PROMPT_DISK_TAG]} GIB=${CFG[PROMPT_DISK_GIB]} WINDOW=${CFG[POOL]} STREAMS=${CFG[PARALLEL]} PROMPT_CACHE_GIB=${CFG[PROMPT_CACHE_GIB]:-unset} THINKING_BUDGET=${CFG[THINKING_BUDGET]:-unset}"
}

# Check payload layout, required files and contract unit files.
preflight_payload_structure() {
  local route_a="$PAYLOAD_DIR/route-a"
  local item unit missing=()
  local -a symlinks=()

  if [[ ! -d "$PAYLOAD_DIR" ]]; then
    add_fail payload_structure "" "payload directory missing: $PAYLOAD_DIR"
    return 0
  fi
  for item in "${ROUTE_A_REQUIRED_FILES[@]}"; do
    [[ -f "$route_a/$item" && ! -L "$route_a/$item" ]] || missing+=("$item")
  done
  for item in scripts systemd ops tools docs archive; do
    [[ -d "$route_a/$item" ]] || missing+=("$item/")
  done
  [[ -d "$PAYLOAD_DIR/engine" ]] || missing+=("engine/")
  [[ -d "$PAYLOAD_DIR/gate-logs" ]] || missing+=("gate-logs/")
  for unit in "${REQUIRED_CLUSTER_UNITS[@]}" "${REQUIRED_RANK3_UNITS[@]}" "${REQUIRED_OPS_UNITS[@]}"; do
    [[ -f "$route_a/systemd/$unit" ]] || missing+=("systemd/$unit")
  done
  [[ -f "$route_a/scripts/external-probe.sh" ]] || missing+=("scripts/external-probe.sh")
  local patch_file="${PAYLOAD_PATCH_FILE:-$PAYLOAD_DIR/route-a-poc.patch}"
  [[ -f "$patch_file" ]] || patch_file="$route_a/route-a-poc.patch"
  if [[ -f "$patch_file" && ! -L "$patch_file" ]]; then
    local patch_sha
    patch_sha="$(sha256sum -- "$patch_file" 2>/dev/null | awk '{print $1}')"
    add_pass payload_patch "" "route-a-poc.patch sha=${patch_sha:0:12} (${patch_file#"$PAYLOAD_DIR"/})"
  else
    add_warn payload_patch "" "route-a-poc.patch absent from payload; manifest will record status=missing"
  fi

  while IFS= read -r item; do
    [[ -n "$item" ]] && symlinks+=("$item")
  done < <(find "$route_a" -maxdepth 4 -type l -printf '%P\n' 2>/dev/null | LC_ALL=C sort)

  if (( ${#missing[@]} > 0 || ${#symlinks[@]} > 0 )); then
    add_fail payload_structure "" "missing=[${missing[*]:-}] symlinks=[${symlinks[*]:-}]"
  else
    add_pass payload_structure "" "route-a/, engine/, gate-logs/ and ${#REQUIRED_CLUSTER_UNITS[@]} cluster + ${#REQUIRED_RANK3_UNITS[@]} rank3 + ${#REQUIRED_OPS_UNITS[@]} ops/whitelist unit files present"
  fi
}

# Bash -n / py_compile syntax checks for payload scripts without writing bytecode.
preflight_payload_syntax() {
  local route_a="$PAYLOAD_DIR/route-a"
  local item file rel failed=() bash_count=0 py_count=0

  if [[ ! -d "$route_a" ]]; then
    add_fail payload_syntax "" "payload route-a directory missing"
    return 0
  fi
  while IFS= read -r file; do
    [[ -n "$file" ]] || continue
    bash_count=$((bash_count + 1))
    rel="${file#"$route_a"/}"
    if ! bash -n -- "$file" 2>/dev/null; then failed+=("bash:$rel"); fi
  done < <(
    find "$route_a" -maxdepth 3 -type f -name '*.sh' -print | LC_ALL=C sort
  )
  while IFS= read -r file; do
    [[ -n "$file" ]] || continue
    rel="${file#"$route_a"/}"
    is_non_release_artifact "$rel" && continue
    py_count=$((py_count + 1))
    if [[ -z "$PYTHON_BIN" ]]; then
      failed+=("py:$rel (no python interpreter)")
    elif ! "$PYTHON_BIN" -c 'import sys; compile(open(sys.argv[1], encoding="utf-8").read(), sys.argv[1], "exec")' "$file" >/dev/null 2>&1; then
      failed+=("py:$rel")
    fi
  done < <(find "$route_a" -maxdepth 3 -type f -name '*.py' -print | LC_ALL=C sort)

  if (( ${#failed[@]} > 0 )); then
    add_fail payload_syntax "" "syntax failures: ${failed[*]}"
  else
    add_pass payload_syntax "" "bash -n: ${bash_count} script(s); python in-memory compile: ${py_count} file(s)"
  fi
}

# Run `python -m py_compile` on copies of payload Python files in an owned temp
# directory (apply only, after preflight; payload trees are never polluted).
verify_payload_python_compile() {
  local route_a="$PAYLOAD_DIR/route-a"
  local file rel temp_dir copy failed=() count=0

  temp_dir="$(mktemp -d "${TMPDIR:-/tmp}/route-a-pycompile.XXXXXX")" || return 1
  while IFS= read -r file; do
    [[ -n "$file" ]] || continue
    rel="${file#"$route_a"/}"
    is_non_release_artifact "$rel" && continue
    count=$((count + 1))
    if [[ -z "$PYTHON_BIN" ]]; then
      failed+=("py:$rel (no python interpreter)")
      break
    fi
    copy="$temp_dir/check_${count}_$(basename -- "$file")"
    if ! cp -- "$file" "$copy" || ! "$PYTHON_BIN" -m py_compile "$copy" >/dev/null 2>&1; then
      failed+=("py:$rel")
    fi
  done < <(find "$route_a" -maxdepth 3 -type f -name '*.py' -print | LC_ALL=C sort)
  rm -rf -- "$temp_dir"

  if (( ${#failed[@]} > 0 )); then
    add_fail python_compile "" "py_compile failures: ${failed[*]}"
    return 1
  fi
  add_pass python_compile "" "python -m py_compile (temp copies): ${count} python file(s)"
  return 0
}

# Check payload engine artifacts and build its deterministic file manifest hash.
preflight_payload_engine() {
  local engine_dir="$PAYLOAD_DIR/engine"
  local rel file hash manifest_lines="" bad=()
  local -a symlinks=()

  if [[ ! -d "$engine_dir" ]]; then
    add_fail payload_engine "" "engine directory missing: $engine_dir"
    return 0
  fi
  while IFS= read -r file; do
    [[ -n "$file" ]] && symlinks+=("$file")
  done < <(find "$engine_dir" -type l -printf '%P\n' 2>/dev/null | LC_ALL=C sort)

  for rel in "${ENGINE_ARTIFACTS[@]}"; do
    file="$engine_dir/$rel"
    if [[ -L "$file" ]]; then
      bad+=("$rel(symlink)")
    elif [[ ! -f "$file" ]]; then
      bad+=("$rel(missing)")
    elif [[ ! -r "$file" ]]; then
      bad+=("$rel(unreadable)")
    elif [[ ! -s "$file" ]]; then
      bad+=("$rel(empty)")
    else
      hash="$(sha256sum -- "$file" | awk '{print $1}')"
      PAYLOAD_ENGINE_HASH["$rel"]="$hash"
    fi
  done

  while IFS= read -r rel; do
    [[ -n "$rel" ]] || continue
    file="$engine_dir/$rel"
    hash="$(sha256sum -- "$file" | awk '{print $1}')"
    manifest_lines+="$hash  $rel"$'\n'
  done < <(find "$engine_dir" -type f -printf '%P\n' | LC_ALL=C sort)

  PAYLOAD_ENGINE_FILE_COUNT="$(find "$engine_dir" -type f 2>/dev/null | wc -l | tr -d ' ')"
  PAYLOAD_ENGINE_MANIFEST_SHA256="$(printf '%s' "$manifest_lines" | sha256sum | awk '{print $1}')"

  if (( ${#bad[@]} > 0 || ${#symlinks[@]} > 0 )); then
    add_fail payload_engine "" "key artifacts=[${bad[*]:-}] symlinks=[${symlinks[*]:-}]"
  else
    add_pass payload_engine "" "key artifacts hashed (native=${PAYLOAD_ENGINE_HASH[native/bin/tensorfold-native]:0:12} lanes=${PAYLOAD_ENGINE_HASH[bin/tf-dsv41-lanes]:0:12} lib=${PAYLOAD_ENGINE_HASH[lib/libtfgrammar.so]:0:12}); files=${PAYLOAD_ENGINE_FILE_COUNT} manifest=${PAYLOAD_ENGINE_MANIFEST_SHA256:0:12}"
  fi
}

# Deterministic sha256 of an engine directory's sorted "hash  relpath" manifest.
# Args: $1 — engine directory.
engine_manifest_sha256_dir() {
  local dir="$1" digest
  [[ -d "$dir" ]] || return 1
  digest="$(
    set -euo pipefail
    cd -- "$dir"
    find . -type f -printf '%P\n' | LC_ALL=C sort | while IFS= read -r rel; do
      [[ -n "$rel" ]] || continue
      h="$(sha256sum -- "$rel" 2>/dev/null | awk '{print $1}')"
      [[ -n "$h" ]] || exit 1
      printf '%s  %s\n' "$h" "$rel"
    done | sha256sum | awk '{print $1}'
  )" || return 1
  [[ "$digest" =~ ^[0-9a-f]{64}$ ]] || return 1
  printf '%s\n' "$digest"
}

# Parse gate-summary.json and print OK:... or ERR:...
# Args: $1 — summary path; $2 — gate dir; $3 — now epoch; $4 — max age hours.
gate_parse_summary() {
  local summary="$1" gate_dir="$2" now="$3" max_hours="$4"
  "$PYTHON_BIN" - "$summary" "$gate_dir" "$now" "$max_hours" <<'PY'
import json
import os
import re
import sys
from datetime import datetime, timezone

summary, gate_dir, now, max_hours = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4])

try:
    with open(summary, encoding="utf-8") as handle:
        data = json.load(handle)
except Exception as exc:  # noqa: BLE001 - reported to the release gate
    print("ERR:parse:" + str(exc))
    sys.exit(0)
if not isinstance(data, dict):
    print("ERR:not a JSON object")
    sys.exit(0)
ok = data.get("ok")
if not (ok is True or (isinstance(ok, str) and ok.strip().lower() in ("true", "ok", "pass", "passed"))):
    print("ERR:ok=" + repr(ok))
    sys.exit(0)

# The JSON's own timestamp must be fresh too: re-uploading an old summary cannot refresh its age.
raw_ts = data.get("timestamp")
if raw_ts is None:
    print("ERR:missing timestamp")
    sys.exit(0)
try:
    if isinstance(raw_ts, (int, float)):
        ts = float(raw_ts)
    elif isinstance(raw_ts, str):
        text = raw_ts.strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        parsed = datetime.fromisoformat(text)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        ts = parsed.timestamp()
    else:
        raise ValueError("unsupported timestamp type")
except Exception as exc:  # noqa: BLE001
    print("ERR:bad timestamp: " + str(exc))
    sys.exit(0)
age = now - ts
if age > max_hours * 3600:
    print(f"ERR:summary timestamp stale: age={int(age)}s > {max_hours}h")
    sys.exit(0)
if ts > now + 300:
    print("ERR:summary timestamp in the future")
    sys.exit(0)

# Validate the suite table so a minimal {"ok": true} cannot bypass test evidence.
suites = data.get("suites")
if not isinstance(suites, dict):
    print("ERR:missing suites")
    sys.exit(0)
required = {
    "snapshot_disk": ("snapshot_disk",),
    "snapshot_store": ("snapshot_store",),
    "prompt_cache": ("prompt_cache",),
    "lanes": ("lanes", "lanes_tests"),
    "native": ("native", "native_tests"),
}
for label, names in required.items():
    found = next((name for name in names if name in suites), None)
    if found is None:
        print(f"ERR:missing suite {label}")
        sys.exit(0)
    entry = suites[found]
    if not isinstance(entry, dict):
        print(f"ERR:suite {found} not an object")
        sys.exit(0)
    passed = int(entry.get("passed", 0) or 0)
    failed = int(entry.get("failed", 0) or 0)
    rc = int(entry.get("rc", 0) or 0)
    if passed <= 0 or failed != 0 or rc != 0:
        print(f"ERR:suite {found} passed={passed} failed={failed} rc={rc}")
        sys.exit(0)
if "server_tests" in suites:
    entry = suites["server_tests"]
    passed = int(entry.get("passed", 0) or 0)
    failed = int(entry.get("failed", 0) or 0)
    rc = int(entry.get("rc", 0) or 0)
    if passed <= 0 or failed != 0 or rc != 0:
        print(f"ERR:suite server_tests passed={passed} failed={failed} rc={rc}")
        sys.exit(0)
if "docs_check" not in suites:
    print("ERR:missing suite docs_check (tools/docs-check.sh drift gate not recorded)")
    sys.exit(0)
entry = suites["docs_check"]
if not isinstance(entry, dict) or int(entry.get("passed", 0) or 0) <= 0 or int(entry.get("failed", 0) or 0) != 0 or int(entry.get("rc", 1) or 0) != 0:
    print("ERR:suite docs_check failed or missing passed/rc=0")
    sys.exit(0)
if "build_test" in suites:
    entry = suites["build_test"]
    passed = int(entry.get("passed", 0) or 0)
    failed = int(entry.get("failed", 0) or 0)
    baseline = str(entry.get("baseline_failure", ""))
    if passed <= 0 or failed > 1 or (failed == 1 and "direct_io" not in baseline):
        print(f"ERR:suite build_test passed={passed} failed={failed} baseline={baseline!r}")
        sys.exit(0)

# Realprobe result must be present, fresh and RC=0 in every matching log.
realprobe_seen = False
for name in sorted(os.listdir(gate_dir)):
    path = os.path.join(gate_dir, name)
    if not os.path.isfile(path) or not re.search(r"realprobe.*\.log", name, re.I):
        continue
    realprobe_seen = True
    rp_age = max(0, now - int(os.stat(path).st_mtime))
    if rp_age > max_hours * 3600:
        print(f"ERR:{name} stale: age={rp_age}s > {max_hours}h")
        sys.exit(0)
    with open(path, encoding="utf-8", errors="replace") as handle:
        rp_text = handle.read()
    rcs = [int(m.group(1)) for m in re.finditer(r"^(?:PROBE_)?RC=(\d+)\s*$", rp_text, re.M)]
    if not rcs or any(rc != 0 for rc in rcs):
        print(f"ERR:{name} RC={rcs or 'missing'} (all realprobe logs must be RC=0)")
        sys.exit(0)
if not realprobe_seen:
    print("ERR:realprobe log missing (expected realprobe*.log with RC=0)")
    sys.exit(0)

# Cross-check the summary against the raw test-last.log counts and require a fresh native build RC=0.
test_log = os.path.join(gate_dir, "test-last.log")
if not os.path.isfile(test_log):
    print("ERR:test-last.log missing beside gate-summary.json")
    sys.exit(0)
t_age = max(0, now - int(os.stat(test_log).st_mtime))
if t_age > max_hours * 3600:
    print(f"ERR:test-last.log stale: age={t_age}s > {max_hours}h")
    sys.exit(0)
with open(test_log, encoding="utf-8", errors="replace") as handle:
    t_text = handle.read()
sections = {}
current = None
for line in t_text.splitlines():
    m = re.match(r"^===\s*(.+?)\s*===\s*$", line)
    if m:
        current = m.group(1).strip().lower()
        sections.setdefault(current, [])
    elif current is not None:
        sections[current].append(line)
for name in ("snapshot_disk", "snapshot_store", "prompt_cache", "lanes_tests", "native_tests"):
    found = next((n for n in (name, name[:-6] if name.endswith("_tests") else name) if n in sections), None)
    if found is None:
        print(f"ERR:test-last.log missing section {name}")
        sys.exit(0)
    body = "\n".join(sections[found])
    ap = re.search(r"^All (\d+) tests passed\.", body, re.M)
    crc = re.findall(r"^RC=(\d+)\s*$", body, re.M)
    entry = suites.get(name) or suites.get(name.replace("_tests", "")) or {}
    if not ap or not crc or crc[-1] != "0" or int(ap.group(1)) != int(entry.get("passed", -1) or -1):
        print(f"ERR:test-last.log {name} disagrees with summary suites")
        sys.exit(0)
native_seen = False
for name in sorted(os.listdir(gate_dir)):
    path = os.path.join(gate_dir, name)
    if not os.path.isfile(path) or name == "test-last.log":
        continue
    if not re.search(r"(native.*build|build.*native|build-last)", name, re.I):
        continue
    native_seen = True
    n_age = max(0, now - int(os.stat(path).st_mtime))
    if n_age > max_hours * 3600:
        print(f"ERR:{name} stale: age={n_age}s > {max_hours}h")
        sys.exit(0)
    with open(path, encoding="utf-8", errors="replace") as handle:
        n_text = handle.read()
    rcs = [int(m.group(1)) for m in re.finditer(r"^RC=(\d+)\s*$", n_text, re.M)]
    if not rcs or any(rc != 0 for rc in rcs):
        print(f"ERR:{name} RC={rcs or 'missing'} (all native build logs must be RC=0)")
        sys.exit(0)
if not native_seen:
    print("ERR:native build log missing beside gate-summary.json")
    sys.exit(0)

detail = []
for key in ("tests", "suites", "status", "summary"):
    if key == "suites":
        continue
    if key in data:
        detail.append(f"{key}={data[key]!r}"[:80])
print("OK:" + ("; ".join(detail) if detail else "ok=true") + f"; suites={len(suites)}; timestamp_age={int(age)}s")
PY
}

# Fallback parser for gate-logs when gate-summary.json is absent (prints OK: or ERR:).
gate_parse_logs() {
  local gate_dir="$1" now="$2" max_hours="$3"
  "$PYTHON_BIN" - "$gate_dir" "$now" "$max_hours" <<'PY'
import os
import re
import sys

gate_dir = sys.argv[1]
now = int(sys.argv[2])
max_hours = int(sys.argv[3])


def emit_err(message):
    print("ERR:" + message)
    sys.exit(0)


test_log = os.path.join(gate_dir, "test-last.log")
if not os.path.isfile(test_log):
    emit_err("gate-summary.json and test-last.log are both missing")
age = max(0, now - int(os.stat(test_log).st_mtime))
if age > max_hours * 3600:
    emit_err(f"test-last.log stale: age={age}s > {max_hours}h")
with open(test_log, encoding="utf-8", errors="replace") as handle:
    text = handle.read()

sections = {}
current = None
for line in text.splitlines():
    match = re.match(r"^===\s*(.+?)\s*===\s*$", line)
    if match:
        current = match.group(1).strip().lower()
        sections.setdefault(current, [])
    elif current is not None:
        sections[current].append(line)

errors = []
required = {
    "snapshot_disk": ("snapshot_disk",),
    "snapshot_store": ("snapshot_store",),
    "prompt_cache": ("prompt_cache",),
    "lanes": ("lanes", "lanes_tests"),
    "native": ("native", "native_tests"),
}
for label, names in required.items():
    found = next((name for name in names if name in sections), None)
    if found is None:
        errors.append(f"missing section {label}")
        continue
    body = "\n".join(sections[found])
    if not re.search(r"^All \d+ tests passed\.\s*$", body, re.M):
        errors.append(f"{found}: missing 'All N tests passed.'")
    if not re.search(r"^RC=0\s*$", body, re.M):
        errors.append(f"{found}: missing RC=0")

if "docs_check" not in sections:
    errors.append("missing section docs_check")
else:
    body = "\n".join(sections["docs_check"])
    if not re.search(r"^RC=0\s*$", body, re.M):
        errors.append("docs_check: missing RC=0")

for section_name in ("build_test", "build_test_full"):
    if section_name not in sections:
        errors.append(f"missing section {section_name}")
        continue
    body_lines = sections[section_name]
    body = "\n".join(body_lines)
    error_lines = [line.strip() for line in body_lines if line.strip().startswith("error:")]
    bad = [line for line in error_lines if "direct_io" not in line]
    if bad:
        errors.append(f"{section_name} unexpected failure: " + bad[0][:120])
    rcs = [int(match.group(1)) for match in re.finditer(r"^RC=(\d+)\s*$", body, re.M)]
    if not rcs:
        errors.append(f"{section_name}: missing RC=")
    elif rcs[-1] == 0:
        if bad:
            errors.append(f"{section_name} RC=0 with unexpected failure")
    elif rcs[-1] == 1:
        if not error_lines or bad or not any("direct_io" in line for line in error_lines):
            errors.append(f"{section_name} RC=1 without the direct_io-only baseline failure")
    else:
        errors.append(f"{section_name} unexpected RC={rcs[-1]}")

realprobe_seen = False
realprobe_ok = False
for name in sorted(os.listdir(gate_dir)):
    path = os.path.join(gate_dir, name)
    if not os.path.isfile(path) or not re.search(r"realprobe.*\.log", name, re.I):
        continue
    realprobe_seen = True
    rp_age = max(0, now - int(os.stat(path).st_mtime))
    if rp_age > max_hours * 3600:
        errors.append(f"{name} stale: age={rp_age}s > {max_hours}h")
        continue
    with open(path, encoding="utf-8", errors="replace") as handle:
        rp_text = handle.read()
    rcs = [int(match.group(1)) for match in re.finditer(r"^(?:PROBE_)?RC=(\d+)\s*$", rp_text, re.M)]
    if rcs and all(rc == 0 for rc in rcs):
        realprobe_ok = True
    else:
        errors.append(f"{name}: RC!=0")
if not realprobe_seen:
    errors.append("realprobe log missing (expected realprobe*.log with RC=0)")
elif not realprobe_ok:
    errors.append("realprobe log RC=0 not found")

build_seen = False
build_ok = False
for name in sorted(os.listdir(gate_dir)):
    path = os.path.join(gate_dir, name)
    if not os.path.isfile(path) or name == "test-last.log":
        continue
    if not re.search(r"(native.*build|build.*native|build-last)", name, re.I):
        continue
    build_seen = True
    build_age = max(0, now - int(os.stat(path).st_mtime))
    if build_age > max_hours * 3600:
        errors.append(f"{name} stale: age={build_age}s > {max_hours}h")
        continue
    with open(path, encoding="utf-8", errors="replace") as handle:
        build_text = handle.read()
    rcs = [int(match.group(1)) for match in re.finditer(r"^RC=(\d+)\s*$", build_text, re.M)]
    if not rcs:
        errors.append(f"{name}: missing RC=")
    elif rcs[-1] == 0:
        build_ok = True
    else:
        errors.append(f"{name}: RC={rcs[-1]}")

if "native_build" in sections:
    build_seen = True
    body = "\n".join(sections["native_build"])
    rcs = [int(match.group(1)) for match in re.finditer(r"^RC=(\d+)\s*$", body, re.M)]
    if rcs and rcs[-1] == 0:
        build_ok = True
    else:
        errors.append("native_build section: RC!=0")

if not build_seen:
    errors.append("native build log missing (expected *build*.log with RC=0)")
elif not build_ok:
    errors.append("native build RC=0 not found")

if errors:
    emit_err("; ".join(errors[:6]))
print(f"OK:logs age={age}s")
PY
}

# Gate logs preflight: require fresh gate-summary.json ok=true, or valid fallback logs.
preflight_gate() {
  local gate_dir="$PAYLOAD_DIR/gate-logs"
  local summary="$gate_dir/gate-summary.json"
  local max_age_hours="${RELEASE_GATE_MAX_AGE_HOURS:-$DEFAULT_GATE_MAX_AGE_HOURS}"
  local now mtime age result

  GATE_MAX_AGE_HOURS="$max_age_hours"
  if [[ ! "$max_age_hours" =~ ^[0-9]+$ ]]; then
    add_fail gate "" "invalid RELEASE_GATE_MAX_AGE_HOURS: $max_age_hours"
    return 0
  fi
  if [[ ! -d "$gate_dir" ]]; then
    add_fail gate "" "gate-logs directory missing: $gate_dir"
    return 0
  fi
  if [[ -z "$PYTHON_BIN" ]]; then
    add_fail gate "" "python interpreter unavailable for gate validation"
    return 0
  fi
  now="$(date +%s)"
  if [[ -f "$summary" ]]; then
    mtime="$(stat -c %Y -- "$summary" 2>/dev/null || echo 0)"
    age=$((now - mtime))
    (( age >= 0 )) || age=0
    if (( age > max_age_hours * 3600 )); then
      add_fail gate "" "gate-summary.json stale: age=${age}s > $((max_age_hours * 3600))s (max ${max_age_hours}h)"
      return 0
    fi
    if ! result="$(gate_parse_summary "$summary" "$gate_dir" "$now" "$max_age_hours" 2>&1)"; then
      add_fail gate "" "gate-summary.json parse error: $result"
      return 0
    fi
    case "$result" in
      OK:*)
        GATE_SOURCE="gate-summary.json"
        GATE_AGE_SECONDS="$age"
        GATE_OK=1
        add_pass gate "" "gate-summary.json ok=true (age=${age}s <= ${max_age_hours}h; ${result#OK:})"
        ;;
      *)
        GATE_SOURCE="gate-summary.json"
        GATE_AGE_SECONDS="$age"
        GATE_OK=0
        add_fail gate "" "gate-summary.json not ok: ${result#ERR:}"
        ;;
    esac
    return 0
  fi

  if ! result="$(gate_parse_logs "$gate_dir" "$now" "$max_age_hours" 2>&1)"; then
    add_fail gate "" "gate log parse error: $result"
    return 0
  fi
  case "$result" in
    OK:*)
      GATE_SOURCE="logs"
      GATE_AGE_SECONDS="${result##*age=}"
      GATE_AGE_SECONDS="${GATE_AGE_SECONDS%s}"
      GATE_OK=1
      add_pass gate "" "gate-summary.json absent; logs satisfy snapshot_disk/store/prompt_cache/lanes/native + direct_io-only build_test/build_test_full + realprobe/native build RC=0 (${result#OK:})"
      ;;
    *)
      GATE_SOURCE="logs"
      GATE_OK=0
      add_fail gate "" "gate logs not acceptable: ${result#ERR:}"
      ;;
  esac
}

# ---------------------------------------------------------------------------
# Node facts and preflight checks
# ---------------------------------------------------------------------------

# SSH target of a worker rank.
# Args: $1 — rank1|rank2|rank3.
node_target() {
  case "${1:-}" in
    rank1) printf '%s\n' "${CFG[WORKER]:-}" ;;
    rank2) printf '%s\n' "${CFG[WORKER2]:-}" ;;
    rank3) printf '%s\n' "${CFG[WORKER3]:-}" ;;
    *) return 1 ;;
  esac
}

# Read a collected node fact (empty when absent).
# Args: $1 — node; $2 — key.
fact() {
  printf '%s' "${NODE_FACT["${1}:${2}"]-}"
}

# Build the read-only probe shell script for one rank.
# Args: $1 — rank0..rank3.
build_probe_script() {
  local node="$1"
  local engine_dir="${CFG[ENGINE_BIN_DIR]:-}"
  local engram_dir data_dir kit_dir container port keyfile old_base etc_dir base_dir
  local template script
  local q_engine q_engram q_data q_kit q_container q_port q_key q_old q_etc q_base

  if [[ "$node" == "rank0" ]]; then
    engram_dir="${CFG[ENGRAM_HOST_DIR]:-}"
  else
    engram_dir="${CFG[WORKER_ENGRAM_DIR]:-}"
  fi
  data_dir="${CFG[DATA_DIR]:-}"
  kit_dir="${CFG[HF_CACHE]:-}/${CFG[KIT_SUB]:-}/kit"
  container="${CFG[CONTAINER_NAME]:-}"
  port="${CFG[PORT]:-}"
  keyfile="$RUN_KEY_FILE"
  old_base="$OLD_DEPLOY_BASE"
  etc_dir="$ETC_SYSTEMD_DIR"
  base_dir="$BASE_DIR"

  q_engine="$(printf '%q' "$engine_dir")"
  q_engram="$(printf '%q' "$engram_dir")"
  q_data="$(printf '%q' "$data_dir")"
  q_kit="$(printf '%q' "$kit_dir")"
  q_container="$(printf '%q' "$container")"
  q_port="$(printf '%q' "$port")"
  q_key="$(printf '%q' "$keyfile")"
  q_old="$(printf '%q' "$old_base")"
  q_etc="$(printf '%q' "$etc_dir")"
  q_base="$(printf '%q' "$base_dir")"

  template="$(cat <<'PROBE_EOF'
set -u
emit() { printf 'R|%s|%s\n' "$1" "$2"; }
emit NODE_HOSTNAME "${HOSTNAME:-unknown}"

engine=@ENGINE@
if [[ -d "$engine" ]]; then emit ENGINE_DIR_STATE ok; else emit ENGINE_DIR_STATE missing; fi
engine_files=(); engine_keys=()
for spec in "native/bin/tensorfold-native:ENGINE_native" "bin/tf-dsv41-lanes:ENGINE_lanes" "lib/libtfgrammar.so:ENGINE_grammar"; do
  rel="${spec%%:*}"; key="${spec#*:}"; f="$engine/$rel"
  if [[ -L "$f" ]]; then emit "$key" "bad:symbolic link"
  elif [[ ! -f "$f" ]]; then emit "$key" "bad:missing"
  elif [[ ! -r "$f" ]]; then emit "$key" "bad:unreadable"
  else engine_files+=("$f"); engine_keys+=("$key"); fi
done
if (( ${#engine_files[@]} > 0 )); then
  while read -r h f; do
    f="${f#\*}"
    for idx in "${!engine_files[@]}"; do
      if [[ "${engine_files[$idx]}" == "$f" ]]; then emit "${engine_keys[$idx]}" "ok:$h"; fi
    done
  done <<< "$(sha256sum -- "${engine_files[@]}" 2>/dev/null || true)"
fi
engine_manifest_sha="$(
  if [[ -d "$engine" ]]; then
    ( set -o pipefail
      cd "$engine" || exit 1
      find . -type f -printf '%P\n' | LC_ALL=C sort | while IFS= read -r rel; do
        [[ -n "$rel" ]] || continue
        h="$(sha256sum -- "$rel" 2>/dev/null | awk '{print $1}')"
        [[ -n "$h" ]] || exit 1
        printf '%s  %s\n' "$h" "$rel"
      done | sha256sum | awk '{print $1}'
    )
  fi
)" || engine_manifest_sha="ERROR"
emit ENGINE_MANIFEST_SHA "${engine_manifest_sha:-ERROR}"

engram=@ENGRAM@
if [[ -d "$engram" ]]; then
  emit ENGRAM_DIR_STATE ok
  for spec in "47:model-00047-of-00048.safetensors" "48:model-00048-of-00048.safetensors"; do
    id="${spec%%:*}"; name="${spec#*:}"; f="$engram/$name"
    info="$(stat -c '%F|%s' -- "$f" 2>/dev/null || echo 'missing|')"
    type="${info%%|*}"; size="${info#*|}"
    emit "ENGRAM_${id}_TYPE" "$type"
    if [[ "$type" == "regular file" ]]; then
      emit "ENGRAM_${id}_SIZE" "$size"
      # Build-key header digest: hash the 8-byte header length plus the JSON header (bounded 256 MiB);
      # invalid/short fixtures fall back to the first 4096 bytes so the hash stays well-defined.
      prefix_bytes=4096
      if [[ "$size" =~ ^[0-9]+$ ]] && (( size >= 8 )); then
        hdr_len="$(od -An -tu8 -N8 -- "$f" 2>/dev/null | tr -d '[:space:]')"
        if [[ "$hdr_len" =~ ^[0-9]+$ ]] && (( hdr_len <= 268435456 )) && (( 8 + hdr_len <= size )); then
          prefix_bytes=$((8 + hdr_len))
        fi
        (( prefix_bytes <= size )) || prefix_bytes=$size
        emit "ENGRAM_${id}_HEADER_SHA" "$(head -c "$prefix_bytes" -- "$f" 2>/dev/null | sha256sum | awk '{print $1}')"
      else
        emit "ENGRAM_${id}_HEADER_SHA" ""
      fi
    else
      emit "ENGRAM_${id}_SIZE" ""
      emit "ENGRAM_${id}_HEADER_SHA" ""
    fi
  done
  total=0; extra=0
  shopt -s nullglob dotglob
  for entry in "$engram"/*; do
    name="${entry##*/}"
    total=$((total + 1))
    case "$name" in
      model-00047-of-00048.safetensors|model-00048-of-00048.safetensors) ;;
      *) extra=$((extra + 1)); emit ENGRAM_EXTRA_NAME "$name" ;;
    esac
  done
  emit ENGRAM_TOTAL "$total"
  emit ENGRAM_EXTRA "$extra"
elif [[ -e "$engram" ]]; then
  emit ENGRAM_DIR_STATE not_dir
else
  emit ENGRAM_DIR_STATE missing
fi

data=@DATA@
kit=@KIT@
model_files=(); model_keys=()
config="$data/model/config.json"
if [[ -f "$config" && -r "$config" ]]; then
  emit MODEL_CONFIG_STATE ok
  model_files+=("$config"); model_keys+=("MODEL_CONFIG_SHA")
else
  emit MODEL_CONFIG_STATE missing
fi
token="$data/dsv41_token_map.json"
if [[ -f "$token" && -r "$token" ]]; then
  emit MODEL_TOKEN_STATE ok
  model_files+=("$token"); model_keys+=("MODEL_TOKEN_SHA")
else
  emit MODEL_TOKEN_STATE missing
fi
if [[ -d "$kit" && -r "$kit" ]]; then
  emit MODEL_KIT_STATE ok
  kit_sums="$kit/SHA256SUMS"
  if [[ -f "$kit_sums" && -r "$kit_sums" ]]; then
    emit MODEL_KIT_SUMS_STATE ok
    model_files+=("$kit_sums"); model_keys+=("MODEL_KIT_SUMS_SHA")
    # Verify every file listed in SHA256SUMS against its bytes. The only allowlisted optional
    # mismatch is the vision encoder's gate_bias_vl.safetensors (known pre-existing kit drift on
    # all 4 nodes); it is surfaced as WARN and its actual content is still cross-node compared.
    verify_out="$( cd "$kit" && sha256sum -c --quiet SHA256SUMS 2>&1 || true )"
    if [[ -z "$verify_out" ]]; then
      emit MODEL_KIT_VERIFY_STATE ok
    else
      failed_paths="$(printf '%s\n' "$verify_out" | sed -n 's/: FAILED$//p' | LC_ALL=C sort)"
      other_lines="$(printf '%s\n' "$verify_out" | grep -vE '(: FAILED$|^sha256sum: WARNING:)' || true)"
      if [[ "$failed_paths" == "vision/gate_bias_vl.safetensors" && -z "$other_lines" ]]; then
        emit MODEL_KIT_VERIFY_STATE warn
        emit MODEL_KIT_VERIFY_DETAIL "allowlisted optional vision/gate_bias_vl.safetensors mismatch"
      else
        emit MODEL_KIT_VERIFY_STATE bad
        emit MODEL_KIT_VERIFY_DETAIL "$(printf '%s' "$verify_out" | head -n1)"
      fi
    fi
    # Content digest of every file listed in SHA256SUMS (actual bytes, not the manifest text),
    # compared across the 4 nodes so same-manifest content drift is still caught.
    kit_content_sha="$( cd "$kit" && awk 'NF>=2 {rel=$2; sub(/^\*/,"",rel); print rel}' SHA256SUMS | LC_ALL=C sort | xargs -r sha256sum 2>/dev/null | LC_ALL=C sort | sha256sum | awk '{print $1}' )"
    emit MODEL_KIT_CONTENT_SHA "$kit_content_sha"
  else
    emit MODEL_KIT_SUMS_STATE missing
    emit MODEL_KIT_VERIFY_STATE missing
    emit MODEL_KIT_CONTENT_SHA ""
  fi
  shopt -s globstar nullglob dotglob
  kit_count=0
  for entry in "$kit"/**; do
    if [[ -f "$entry" ]]; then kit_count=$((kit_count + 1)); fi
  done
  emit MODEL_KIT_FILE_COUNT "$kit_count"
else
  emit MODEL_KIT_STATE missing
fi
if (( ${#model_files[@]} > 0 )); then
  while read -r h f; do
    f="${f#\*}"
    for idx in "${!model_files[@]}"; do
      if [[ "${model_files[$idx]}" == "$f" ]]; then emit "${model_keys[$idx]}" "$h"; fi
    done
  done <<< "$(sha256sum -- "${model_files[@]}" 2>/dev/null || true)"
fi

container=@CONTAINER@
inspect="$(docker inspect -f '{{.State.Running}}{{println}}{{range .Config.Env}}{{println .}}{{end}}' "$container" 2>/dev/null || echo error)"
running="${inspect%%$'\n'*}"
emit CONTAINER_RUNNING "$running"
env_out=""
if [[ "$inspect" == *$'\n'* ]]; then env_out="${inspect#*$'\n'}"; fi
while IFS='=' read -r env_key env_value; do
  case "$env_key" in
    TF_DS_PROMPT_DISK_GIB|TF_DS_PROMPT_DISK_TAG|TF_DS_WINDOW|TF_DS_STREAMS)
      emit "ENV_$env_key" "$env_value" ;;
  esac
done <<< "$env_out"

df_out="$(df -P -B1 / 2>/dev/null || true)"
disk_avail=""
while read -r fs blocks used avail capacity mount_point; do
  [[ "$fs" == "Filesystem" ]] && continue
  if [[ "$avail" =~ ^[0-9]+$ ]]; then disk_avail="$avail"; break; fi
done <<< "$df_out"
if [[ "$disk_avail" =~ ^[0-9]+$ ]]; then emit DISK_AVAIL_BYTES "$disk_avail"; else emit DISK_AVAIL_BYTES ERROR; fi

free_out="$(free -m 2>/dev/null || true)"
mem_avail=""; swap_used=""
while read -r label total used free shared cache avail; do
  case "$label" in
    Mem:) mem_avail="$avail" ;;
    Swap:) swap_used="$used" ;;
  esac
done <<< "$free_out"
emit MEM_AVAILABLE_MIB "${mem_avail:-ERROR}"
emit SWAP_USED_MIB "${swap_used:-ERROR}"

port=@PORT@
port_listening=error
if command -v ss >/dev/null 2>&1; then
  port_listening=0
  ss_out="$(ss -ltn 2>/dev/null || true)"
  while read -r state recvq sendq local_addr peer rest; do
    [[ "$state" == "State" ]] && continue
    if [[ "${local_addr##*[:.]}" == "$port" ]]; then port_listening=1; break; fi
  done <<< "$ss_out"
fi
emit PORT_LISTENING "$port_listening"

keyfile=@KEYFILE@
info="$(stat -c '%F|%a|%s' -- "$keyfile" 2>/dev/null || echo 'missing||')"
type="${info%%|*}"; rest="${info#*|}"; mode="${rest%%|*}"; bytes="${rest#*|}"
if [[ "$type" != "regular file" ]]; then
  emit KEY_STATE "bad:$type"
elif [[ ! -r "$keyfile" ]]; then
  emit KEY_STATE unreadable
elif [[ ! -s "$keyfile" ]]; then
  emit KEY_STATE empty
else
  emit KEY_STATE ok
  emit KEY_MODE "${mode:-unknown}"
  emit KEY_BYTES "${bytes:-unknown}"
fi

base=@BASE@
old_base=@OLD_BASE@
etc=@ETC_SYSTEMD@
if [[ -f "$old_base/systemd/dsv41-flash-uncensored.service" ]]; then emit OLD_UNIT_STATE ok; else emit OLD_UNIT_STATE missing; fi
if [[ -f "$old_base/systemd/dsv41-api-whitelist.service" ]]; then emit WHITELIST_UNIT_STATE ok; else emit WHITELIST_UNIT_STATE missing; fi
if [[ -f "$old_base/ops/dsv41-api-whitelist.sh" ]]; then emit WHITELIST_SCRIPT_STATE ok; else emit WHITELIST_SCRIPT_STATE missing; fi
if [[ -f "$base/systemd/dsv41-flash-uncensored.rollback-env.conf" ]]; then emit ROLLBACK_DROPIN_STATE ok; else emit ROLLBACK_DROPIN_STATE missing; fi
if [[ -e "$etc/dsv41-flash-uncensored.service" ]]; then emit ETC_OLD_UNIT_STATE ok; else emit ETC_OLD_UNIT_STATE missing; fi
emit NODE_DONE 1
PROBE_EOF
)"
  script="${template//@ENGINE@/$q_engine}"
  script="${script//@ENGRAM@/$q_engram}"
  script="${script//@DATA@/$q_data}"
  script="${script//@KIT@/$q_kit}"
  script="${script//@CONTAINER@/$q_container}"
  script="${script//@PORT@/$q_port}"
  script="${script//@KEYFILE@/$q_key}"
  script="${script//@BASE@/$q_base}"
  script="${script//@OLD_BASE@/$q_old}"
  script="${script//@ETC_SYSTEMD@/$q_etc}"
  printf '%s\n' "$script"
}

# Run a command locally (rank0) or over ssh (workers). Stdin passes through to ssh.
# Args: $1 — node; $2 — shell script string.
run_node_cmd() {
  local node="$1"
  local cmd="$2"
  if [[ "$node" == "rank0" ]]; then
    bash -c "$cmd"
  else
    local target
    target="$(node_target "$node")" || return 1
    [[ -n "$target" ]] || return 1
    "$SSH_BIN" -o BatchMode=yes -o ConnectTimeout=10 -o StrictHostKeyChecking=accept-new \
      "$target" "bash -c $(printf '%q' "$cmd")"
  fi
}

# Collect all probe facts for one node into NODE_FACT.
# Args: $1 — rank0..rank3.
collect_node_facts() {
  local node="$1"
  local script output tag key value

  script="$(build_probe_script "$node")" || return 1
  if ! output="$(run_node_cmd "$node" "$script" 2>&1)"; then
    NODE_FACT["$node:PROBE_ERROR"]="$(printf '%s' "$output" | tail -n 2 | tr '\n' ' ')"
    return 1
  fi
  while IFS='|' read -r tag key value; do
    [[ "$tag" == "R" ]] || continue
    NODE_FACT["$node:$key"]="$value"
  done < <(printf '%s\n' "$output")
  if [[ "$(fact "$node" NODE_DONE)" != "1" ]]; then
    NODE_FACT["$node:PROBE_ERROR"]="probe output incomplete: $(printf '%s' "$output" | tail -n 1)"
    return 1
  fi
  return 0
}

# Check one node's current engine artifact readability/hashes.
# Args: $1 — node.
check_node_engine() {
  local node="$1" index rel key value manifest_sha
  local -a bad=()

  for index in "${!ENGINE_ARTIFACTS[@]}"; do
    rel="${ENGINE_ARTIFACTS[$index]}"
    key="${ENGINE_FACT_KEYS[$index]}"
    value="$(fact "$node" "$key")"
    if [[ "$value" == ok:* ]]; then
      CURRENT_ENGINE_HASH["$node:$rel"]="${value#ok:}"
    else
      bad+=("$rel=${value:-empty}")
    fi
  done
  manifest_sha="$(fact "$node" ENGINE_MANIFEST_SHA)"
  if [[ "$manifest_sha" =~ ^[0-9a-f]{64}$ ]]; then
    CURRENT_ENGINE_MANIFEST["$node"]="$manifest_sha"
  else
    bad+=("manifest=${manifest_sha:-missing}")
  fi
  if (( ${#bad[@]} > 0 )); then
    add_fail engine_hashes "$node" "engine artifacts unavailable: ${bad[*]}"
  else
    add_pass engine_hashes "$node" "3 key artifacts readable and hashed; dir=${CURRENT_ENGINE_HASH["$node:native/bin/tensorfold-native"]:0:12}; manifest=${CURRENT_ENGINE_MANIFEST["$node"]:0:12}"
  fi
}

# Check one node's Engram build-key inputs (exactly 2 regular non-symlink files).
# Args: $1 — node.
check_node_engram() {
  local node="$1"
  local state total extra type47 type48 size47 size48 header47 header48 summary=""
  local -a bad=()

  state="$(fact "$node" ENGRAM_DIR_STATE)"
  if [[ "$state" != "ok" ]]; then
    add_fail engram "$node" "engram directory invalid (state=${state:-missing}); expected exactly 2 regular safetensors files"
    return 0
  fi
  total="$(fact "$node" ENGRAM_TOTAL)"
  extra="$(fact "$node" ENGRAM_EXTRA)"
  type47="$(fact "$node" ENGRAM_47_TYPE)"
  type48="$(fact "$node" ENGRAM_48_TYPE)"
  size47="$(fact "$node" ENGRAM_47_SIZE)"
  size48="$(fact "$node" ENGRAM_48_SIZE)"
  header47="$(fact "$node" ENGRAM_47_HEADER_SHA)"
  header48="$(fact "$node" ENGRAM_48_HEADER_SHA)"

  [[ "$type47" == "regular file" ]] || bad+=("model-00047-of-00048.safetensors type='${type47:-missing}' (must be regular file, not symlink)")
  [[ "$type48" == "regular file" ]] || bad+=("model-00048-of-00048.safetensors type='${type48:-missing}' (must be regular file, not symlink)")
  [[ "$total" == "2" ]] || bad+=("entry count=${total:-?} (expected exactly 2)")
  [[ "$extra" == "0" ]] || bad+=("extra entries=${extra:-?}")
  [[ "$size47" =~ ^[1-9][0-9]*$ ]] || bad+=("size47='${size47}' invalid")
  [[ "$size48" =~ ^[1-9][0-9]*$ ]] || bad+=("size48='${size48}' invalid")
  [[ "$header47" =~ ^[0-9a-f]{64}$ ]] || bad+=("model-00047 header sha='${header47}' invalid")
  [[ "$header48" =~ ^[0-9a-f]{64}$ ]] || bad+=("model-00048 header sha='${header48}' invalid")

  if (( ${#bad[@]} > 0 )); then
    add_fail engram "$node" "${bad[*]}"
    return 0
  fi
  ENGRAM_SIZES["$node:47"]="$size47"
  ENGRAM_SIZES["$node:48"]="$size48"
  ENGRAM_HEADERS["$node:47"]="$header47"
  ENGRAM_HEADERS["$node:48"]="$header48"
  add_pass engram "$node" "2 regular files: model-00047-of-00048.safetensors (${size47} B header=${header47:0:12}), model-00048-of-00048.safetensors (${size48} B header=${header48:0:12})"
}

# Check one node's config.json, token map and kit inputs.
# Args: $1 — node.
check_node_model_assets() {
  local node="$1"
  local config_state token_state kit_state kit_sums_state kit_count config_sha token_sha kit_sha
  local -a bad=()

  config_state="$(fact "$node" MODEL_CONFIG_STATE)"
  token_state="$(fact "$node" MODEL_TOKEN_STATE)"
  kit_state="$(fact "$node" MODEL_KIT_STATE)"
  kit_sums_state="$(fact "$node" MODEL_KIT_SUMS_STATE)"
  local kit_verify_state="$(fact "$node" MODEL_KIT_VERIFY_STATE)" kit_content_sha="$(fact "$node" MODEL_KIT_CONTENT_SHA)"
  kit_count="$(fact "$node" MODEL_KIT_FILE_COUNT)"
  config_sha="$(fact "$node" MODEL_CONFIG_SHA)"
  token_sha="$(fact "$node" MODEL_TOKEN_SHA)"
  kit_sha="$(fact "$node" MODEL_KIT_SUMS_SHA)"

  [[ "$config_state" == "ok" ]] || bad+=("model/config.json state=${config_state:-missing}")
  [[ "$token_state" == "ok" ]] || bad+=("dsv41_token_map.json state=${token_state:-missing}")
  [[ "$kit_state" == "ok" ]] || bad+=("kit dir state=${kit_state:-missing}")
  [[ "$kit_sums_state" == "ok" ]] || bad+=("kit/SHA256SUMS state=${kit_sums_state:-missing}")
  [[ "$kit_content_sha" =~ ^[0-9a-f]{64}$ ]] || bad+=("kit content digest='${kit_content_sha}' invalid")
  [[ "$kit_count" =~ ^[1-9][0-9]*$ ]] || bad+=("kit file count='${kit_count}' invalid")
  case "$kit_verify_state" in
    ok) ;;
    warn) add_warn model_assets_kit "$node" "kit/SHA256SUMS verify=warn (allowlisted optional vision/gate_bias_vl.safetensors mismatch on all nodes; actual content cross-node checked)" ;;
    *) bad+=("kit/SHA256SUMS verify=${kit_verify_state:-missing} detail=$(fact "$node" MODEL_KIT_VERIFY_DETAIL)") ;;
  esac

  if (( ${#bad[@]} > 0 )); then
    add_fail model_assets "$node" "${bad[*]}"
    return 0
  fi
  MODEL_FACTS["$node:config"]="$config_sha"
  MODEL_FACTS["$node:token"]="$token_sha"
  MODEL_FACTS["$node:kit"]="$kit_sha"
  MODEL_FACTS["$node:kit_count"]="$kit_count"
  MODEL_FACTS["$node:kit_content"]="$kit_content_sha"
  add_pass model_assets "$node" "config.json sha=${config_sha:0:12} token_map sha=${token_sha:0:12} kit files=${kit_count} kit SHA256SUMS sha=${kit_sha:0:12} content=${kit_content_sha:0:12} verify=${kit_verify_state}"
}

# Check one node's container state and TF_DS_* env against payload local.sh/config.
# Args: $1 — node.
check_node_container() {
  local node="$1" running var actual
  local -a bad=()
  local -A expected=(
    [TF_DS_PROMPT_DISK_GIB]="${CFG[PROMPT_DISK_GIB]:-}"
    [TF_DS_PROMPT_DISK_TAG]="${CFG[PROMPT_DISK_TAG]:-}"
    [TF_DS_WINDOW]="${CFG[POOL]:-}"
    [TF_DS_STREAMS]="${CFG[PARALLEL]:-}"
  )

  running="$(fact "$node" CONTAINER_RUNNING)"
  if [[ "$running" != "true" ]]; then
    add_fail container_env "$node" "container ${CFG[CONTAINER_NAME]:-?} not running (state='${running:-missing}')"
    return 0
  fi
  for var in TF_DS_PROMPT_DISK_GIB TF_DS_PROMPT_DISK_TAG TF_DS_WINDOW TF_DS_STREAMS; do
    actual="$(fact "$node" "ENV_$var")"
    [[ "$actual" == "${expected[$var]}" ]] || bad+=("$var='${actual}' expected '${expected[$var]}'")
  done
  if (( ${#bad[@]} > 0 )); then
    add_fail container_env "$node" "${bad[*]}"
  else
    add_pass container_env "$node" "running; GIB=${expected[TF_DS_PROMPT_DISK_GIB]} TAG=${expected[TF_DS_PROMPT_DISK_TAG]} WINDOW=${expected[TF_DS_WINDOW]} STREAMS=${expected[TF_DS_STREAMS]}"
  fi
}

# Check one node's root disk headroom (quota + 10% + 5 GiB safety floor).
# Args: $1 — node.
check_node_disk() {
  local node="$1" quota required_gib required_bytes avail avail_gib
  quota="${CFG[PROMPT_DISK_GIB]:-0}"
  required_gib=$(( quota + (quota * DISK_HEADROOM_PERCENT) / 100 + DISK_HEADROOM_FLOOR_GIB ))
  required_bytes=$(( required_gib * 1073741824 ))
  avail="$(fact "$node" DISK_AVAIL_BYTES)"
  if [[ ! "$avail" =~ ^[0-9]+$ ]]; then
    add_fail disk "$node" "root disk available unavailable (df value='${avail:-empty}')"
    return 0
  fi
  avail_gib="$(awk -v bytes="$avail" 'BEGIN { printf "%.1f", bytes / 1073741824 }')"
  if (( avail >= required_bytes )); then
    add_pass disk "$node" "root available ${avail_gib} GiB >= required ${required_gib} GiB (quota ${quota} GiB + ${DISK_HEADROOM_PERCENT}% + ${DISK_HEADROOM_FLOOR_GIB} GiB)"
  else
    add_fail disk "$node" "root available ${avail_gib} GiB < required ${required_gib} GiB (quota ${quota} GiB + ${DISK_HEADROOM_PERCENT}% + ${DISK_HEADROOM_FLOOR_GIB} GiB)"
  fi
}

# Check one node's MemAvailable >= 20 GiB (swap usage is reported for context).
# Args: $1 — node.
check_node_memory() {
  local node="$1" avail swap minimum="${RELEASE_MIN_AVAILABLE_MIB:-$DEFAULT_MIN_AVAILABLE_MIB}"
  avail="$(fact "$node" MEM_AVAILABLE_MIB)"
  swap="$(fact "$node" SWAP_USED_MIB)"

  if [[ ! "$minimum" =~ ^[0-9]+$ ]]; then
    add_fail memory "$node" "invalid RELEASE_MIN_AVAILABLE_MIB: $minimum"
    return 0
  fi
  if [[ ! "$avail" =~ ^[0-9]+$ ]]; then
    add_fail memory "$node" "MemAvailable unavailable (free value='${avail:-empty}')"
    return 0
  fi
  if (( avail >= minimum )); then
    add_pass memory "$node" "MemAvailable=${avail} MiB >= ${minimum} MiB (SwapUsed=${swap} MiB recorded only; no swap delta threshold)"
  else
    add_fail memory "$node" "MemAvailable=${avail} MiB < required ${minimum} MiB (SwapUsed=${swap} MiB recorded only; no swap delta threshold)"
  fi
}

# Check API port state: rank0 listens, workers must keep 8888 free.
# Args: $1 — node.
check_node_port() {
  local node="$1" port="${CFG[PORT]:-}" listening expected
  listening="$(fact "$node" PORT_LISTENING)"

  if [[ "$listening" != "0" && "$listening" != "1" ]]; then
    add_fail port "$node" "ss unavailable (value='${listening:-empty}')"
    return 0
  fi
  if [[ "$node" == "rank0" ]]; then
    expected=1
    if [[ "$listening" == "$expected" ]]; then
      add_pass port "$node" "port ${port} listening on rank0"
    else
      add_fail port "$node" "port ${port} not listening on rank0 although the service container is expected running"
    fi
  else
    expected=0
    if [[ "$listening" == "$expected" ]]; then
      add_pass port "$node" "port ${port} free on worker"
    else
      add_fail port "$node" "port ${port} unexpectedly listening on worker"
    fi
  fi
}

# Check rank0 API key readability without printing its value.
check_api_key() {
  local state mode bytes
  state="$(fact rank0 KEY_STATE)"
  if [[ "$state" != "ok" ]]; then
    add_fail api_key rank0 "live API key unreadable (state='${state:-missing}'; expected readable regular non-empty file; value never printed)"
    return 0
  fi
  mode="$(fact rank0 KEY_MODE)"
  bytes="$(fact rank0 KEY_BYTES)"
  if [[ "$mode" == "600" ]]; then
    add_pass api_key rank0 "readable regular non-empty file (${bytes} bytes, mode ${mode}); key value never printed"
  else
    add_warn api_key rank0 "readable regular non-empty file (${bytes} bytes, mode ${mode:-unknown}); expected mode 600; key value never printed"
  fi
}

# Check rank0 rollback assets (old unit, rollback drop-in, whitelist unit, old unit link).
check_rollback_assets() {
  local -a missing=()

  [[ "$(fact rank0 OLD_UNIT_STATE)" == "ok" ]] || missing+=("$OLD_DEPLOY_BASE/systemd/dsv41-flash-uncensored.service")
  [[ "$(fact rank0 WHITELIST_UNIT_STATE)" == "ok" ]] || missing+=("$OLD_DEPLOY_BASE/systemd/dsv41-api-whitelist.service")
  [[ "$(fact rank0 WHITELIST_SCRIPT_STATE)" == "ok" ]] || missing+=("$OLD_DEPLOY_BASE/ops/dsv41-api-whitelist.sh")
  [[ "$(fact rank0 ROLLBACK_DROPIN_STATE)" == "ok" ]] || missing+=("$BASE_DIR/systemd/dsv41-flash-uncensored.rollback-env.conf")
  [[ "$(fact rank0 ETC_OLD_UNIT_STATE)" == "ok" ]] || missing+=("$ETC_SYSTEMD_DIR/dsv41-flash-uncensored.service")
  [[ -f "$PAYLOAD_DIR/route-a/systemd/dsv41-flash-uncensored.rollback-env.conf" ]] ||
    missing+=("payload systemd/dsv41-flash-uncensored.rollback-env.conf")

  if (( ${#missing[@]} > 0 )); then
    add_fail rollback_assets rank0 "missing rollback assets: ${missing[*]}"
  else
    add_pass rollback_assets rank0 "old unit, rollback drop-in, whitelist unit/script and /etc old unit link present"
  fi
}

# Cross-node engine hash equality (and note whether an upgrade is pending).
check_engine_cluster_equal() {
  local node index rel hash ref patch_pending=0
  local -a bad=() details=()
  local ref_node="rank0"
  local manifest_ref="${CURRENT_ENGINE_MANIFEST[rank0]:-}"

  if [[ -n "$manifest_ref" ]]; then
    for node in rank1 rank2 rank3; do
      if [[ "${CURRENT_ENGINE_MANIFEST[$node]:-}" != "$manifest_ref" ]]; then
        bad+=("manifest differs: ${ref_node}=${manifest_ref:0:12} $node=${CURRENT_ENGINE_MANIFEST[$node]:-missing}")
      fi
    done
    if [[ -n "${PAYLOAD_ENGINE_MANIFEST_SHA256:-}" && "$PAYLOAD_ENGINE_MANIFEST_SHA256" != "$manifest_ref" ]]; then
      patch_pending=1
    fi
  fi
  for index in "${!ENGINE_ARTIFACTS[@]}"; do
    rel="${ENGINE_ARTIFACTS[$index]}"
    hash="${CURRENT_ENGINE_HASH["$ref_node:$rel"]:-}"
    if [[ -z "$hash" ]]; then
      bad+=("$rel missing on $ref_node")
      continue
    fi
    for node in rank1 rank2 rank3; do
      if [[ "${CURRENT_ENGINE_HASH["$node:$rel"]:-}" != "$hash" ]]; then
        bad+=("$rel differs: ${ref_node}=${hash:0:12} ${node}=${CURRENT_ENGINE_HASH["$node:$rel"]:-missing}")
      fi
    done
    if [[ -n "${PAYLOAD_ENGINE_HASH[$rel]:-}" && "${PAYLOAD_ENGINE_HASH[$rel]}" != "$hash" ]]; then
      patch_pending=1
    fi
    details+=("$rel=${hash:0:12}")
  done
  if (( ${#bad[@]} > 0 )); then
    add_fail engine_cluster_equal "" "current engine differs across nodes: ${bad[*]}"
  elif (( patch_pending == 1 )); then
    add_pass engine_cluster_equal "" "all 4 nodes equal current engine (${details[*]}; manifest=${manifest_ref:0:12}); payload engine differs -> upgrade pending"
  else
    add_pass engine_cluster_equal "" "all 4 nodes equal payload engine (${details[*]}; manifest=${manifest_ref:0:12})"
  fi
}

# Cross-node Engram shard size and header-digest equality (no 100GB payload hashing).
check_engram_sizes_equal() {
  local node key ref ref_header node_size node_header
  local -a bad=()
  for key in 47 48; do
    ref="${ENGRAM_SIZES["rank0:$key"]:-}"
    ref_header="${ENGRAM_HEADERS["rank0:$key"]:-}"
    [[ -n "$ref" ]] || { bad+=("rank0 shard $key size missing"); continue; }
    [[ -n "$ref_header" ]] || { bad+=("rank0 shard $key header sha missing"); continue; }
    for node in rank1 rank2 rank3; do
      node_size="${ENGRAM_SIZES["$node:$key"]:-}"
      node_header="${ENGRAM_HEADERS["$node:$key"]:-}"
      [[ "$node_size" == "$ref" ]] ||
        bad+=("shard $key size: rank0=$ref $node=${node_size:-missing}")
      [[ "$node_header" == "$ref_header" ]] ||
        bad+=("shard $key header: rank0=${ref_header:0:12} $node=${node_header:-missing}")
    done
  done
  if (( ${#bad[@]} > 0 )); then
    add_fail engram_sizes "" "engram shard size/header differ: ${bad[*]}"
  else
    add_pass engram_sizes "" "shard 47=${ENGRAM_SIZES["rank0:47"]} B header=${ENGRAM_HEADERS["rank0:47"]:0:12}, shard 48=${ENGRAM_SIZES["rank0:48"]} B header=${ENGRAM_HEADERS["rank0:48"]:0:12} identical on 4 nodes"
  fi
}

# Cross-node model asset hash consistency.
check_model_assets_equal() {
  local node key ref
  local -a bad=()
  for key in config token kit kit_count kit_content; do
    ref="${MODEL_FACTS["rank0:$key"]:-}"
    [[ -n "$ref" ]] || { bad+=("rank0 $key missing"); continue; }
    for node in rank1 rank2 rank3; do
      [[ "${MODEL_FACTS["$node:$key"]:-}" == "$ref" ]] ||
        bad+=("$key: rank0=$ref $node=${MODEL_FACTS["$node:$key"]:-missing}")
    done
  done
  if (( ${#bad[@]} > 0 )); then
    add_fail model_assets_cluster "" "config.json/token_map/kit differ across nodes: ${bad[*]}"
  else
    add_pass model_assets_cluster "" "config.json/token_map/kit file count/SHA256SUMS identical on 4 nodes"
  fi
}

# Collect facts from 4 nodes and run node/cross-node preflight checks.
preflight_nodes() {
  local node
  local -a nodes=(rank0 rank1 rank2 rank3)
  local -a reachable=()
  local all_reachable=1

  if [[ -z "${CFG[ENGINE_BIN_DIR]:-}" || -z "${CFG[ENGRAM_HOST_DIR]:-}" ]]; then
    add_fail node_preflight "" "skipped: payload config could not be evaluated"
    return 0
  fi
  for node in "${nodes[@]}"; do
    if collect_node_facts "$node"; then
      reachable+=("$node")
      add_pass node_reachable "$node" "probe answered on host $(fact "$node" NODE_HOSTNAME)"
    else
      all_reachable=0
      add_fail node_reachable "$node" "probe failed (ssh/local unreachable or incomplete): $(fact "$node" PROBE_ERROR)"
    fi
  done
  for node in "${reachable[@]}"; do
    check_node_engine "$node"
    check_node_engram "$node"
    check_node_model_assets "$node"
    check_node_container "$node"
    check_node_disk "$node"
    check_node_memory "$node"
    check_node_port "$node"
  done
  if (( all_reachable == 1 )); then
    check_engine_cluster_equal
    check_engram_sizes_equal
    check_model_assets_equal
    check_api_key
    check_rollback_assets
  else
    add_fail cluster_checks "" "cross-node consistency not evaluated because at least one node was unreachable"
  fi
}

# Engine-only preflight: payload engine + config + node reachability/backup feasibility.
preflight_engine_only() {
  local node
  local -a nodes=(rank0 rank1 rank2 rank3)
  local -a reachable=()

  preflight_payload_engine
  if [[ -z "${CFG[ENGINE_BIN_DIR]:-}" ]]; then
    add_fail payload_config "" "config evaluation unavailable; cannot locate engine"
    return 0
  fi
  for node in "${nodes[@]}"; do
    if collect_node_facts "$node"; then
      reachable+=("$node")
      if [[ "$(fact "$node" ENGINE_DIR_STATE)" == "ok" ]]; then
        add_pass node_reachable "$node" "probe answered on host $(fact "$node" NODE_HOSTNAME); engine dir present"
      else
        add_fail node_reachable "$node" "engine directory missing on node; cannot back up before distribution"
      fi
    else
      add_fail node_reachable "$node" "probe failed: $(fact "$node" PROBE_ERROR)"
    fi
  done
}

# Run all preflight checks for the selected mode.
run_preflight() {
  detect_python
  if (( ENGINE_ONLY == 1 )); then
    evaluate_payload_config "$PAYLOAD_DIR/route-a"
    resolve_snapshot_engine_version
    preflight_engine_only
    return 0
  fi
  preflight_payload_structure
  evaluate_payload_config "$PAYLOAD_DIR/route-a"
  resolve_snapshot_engine_version
  preflight_payload_engine
  preflight_payload_syntax
  preflight_gate
  preflight_nodes
}

# ---------------------------------------------------------------------------
# Apply helpers: backup, install, switch, rollback, manifest
# ---------------------------------------------------------------------------

# Turn a packager-shipped file mode into an install mode (shebang -> 0755, else 0644).
# Args: $1 — source file.
file_mode_for() {
  local source="$1"
  if head -c 2 -- "$source" 2>/dev/null | grep -q '^#!'; then
    printf '0755\n'
  else
    printf '0644\n'
  fi
}


# True when a relative path is a generated/non-release artifact that must never
# be installed, manifested, or counted as drift (bytecode, editor/backup copies).
# Args: $1 — relative path.
is_non_release_artifact() {
  local rel="${1#./}"

  case "$rel" in
    */__pycache__/*|__pycache__/*) return 0 ;;
  esac
  case "${rel##*/}" in
    *.pyc|*.pyo|*.bak.*) return 0 ;;
  esac
  return 1
}

# Print absolute installed paths for the payload route-a allowlist (BASE items only).
# Skips hidden/VCS/mimosa paths and non-release artifacts; never scans BASE itself,
# so external files written under BASE are never absorbed into the manifest.
payload_route_a_paths() {
  local route_a="$PAYLOAD_DIR/route-a"
  local item source file rel

  for item in "${ROUTE_A_ITEMS[@]}"; do
    source="$route_a/$item"
    if [[ -d "$source" ]]; then
      while IFS= read -r file; do
        [[ -n "$file" ]] || continue
        rel="${file#"$source"/}"
        case "$rel" in .*|*/.git/*|*/.mimosa/*) continue ;; esac
        is_non_release_artifact "$rel" && continue
        printf '%s\n' "$BASE_DIR/$item/$rel"
      done < <(find "$source" -type f -print | LC_ALL=C sort)
    elif [[ -f "$source" ]]; then
      printf '%s\n' "$BASE_DIR/$item"
    fi
  done
}

# Print all managed installed paths: payload route-a allowlist + payload engine
# files mapped to BASE/engine + payload systemd units installed under ETC.
payload_managed_paths() {
  local route_a="$PAYLOAD_DIR/route-a"
  local file rel unit_file unit_name

  payload_route_a_paths
  if [[ -d "$PAYLOAD_DIR/engine" ]]; then
    while IFS= read -r file; do
      [[ -n "$file" ]] || continue
      rel="${file#"$PAYLOAD_DIR/engine"/}"
      is_non_release_artifact "$rel" && continue
      printf '%s\n' "$BASE_DIR/engine/$rel"
    done < <(find "$PAYLOAD_DIR/engine" -type f -print | LC_ALL=C sort)
  fi
  if [[ -d "$route_a/systemd" ]]; then
    while IFS= read -r unit_file; do
      [[ -n "$unit_file" ]] || continue
      unit_name="$(basename -- "$unit_file")"
      printf '%s\n' "$ETC_SYSTEMD_DIR/$unit_name"
    done < <(find "$route_a/systemd" -maxdepth 1 -type f \( -name '*.service' -o -name '*.timer' \) -print | LC_ALL=C sort)
  fi
}

# Resolve and validate the manual snapshot_engine_version constant from the
# payload patch/metadata or RELEASE_SNAPSHOT_ENGINE_VERSION. Missing metadata is
# a WARN (transition) so existing payloads keep passing dry-run.
resolve_snapshot_engine_version() {
  local file candidate value="" source=""
  local -a candidates=()

  SNAPSHOT_ENGINE_VERSION=""
  SNAPSHOT_ENGINE_VERSION_SOURCE=""
  SNAPSHOT_ENGINE_VERSION_STATUS="missing"
  if [[ -n "${RELEASE_SNAPSHOT_ENGINE_VERSION:-}" ]]; then
    value="$RELEASE_SNAPSHOT_ENGINE_VERSION"
    source="env"
  else
    candidates+=("${PAYLOAD_PATCH_FILE:-$PAYLOAD_DIR/route-a-poc.patch}" "$PAYLOAD_DIR/route-a/route-a-poc.patch")
    while IFS= read -r candidate; do
      [[ -n "$candidate" ]] || continue
      candidates+=("$candidate")
    done < <(find "$PAYLOAD_DIR/route-a/patches" -maxdepth 1 -type f -name '*.patch' -print 2>/dev/null | LC_ALL=C sort)
    for file in "${candidates[@]}"; do
      [[ -f "$file" ]] || continue
      value="$(grep -oE 'snapshot_engine_version[[:space:]]*=[[:space:]]*"[^"]+"' -- "$file" 2>/dev/null | head -n 1 | sed -E 's/.*"([^"]+)".*/\1/')"
      if [[ -n "$value" ]]; then
        source="${file#"$PAYLOAD_DIR"/}"
        [[ "$source" != "$file" ]] || source="$file"
        break
      fi
    done
  fi
  if [[ -z "$value" ]]; then
    add_warn snapshot_engine_version "" "snapshot_engine_version not found in payload patch/metadata (transition: set RELEASE_SNAPSHOT_ENGINE_VERSION to record/validate the saved-state layout constant)"
    return 0
  fi
  if [[ ! "$value" =~ ^[A-Za-z0-9._-]+$ ]]; then
    SNAPSHOT_ENGINE_VERSION_STATUS="invalid"
    add_fail snapshot_engine_version "" "invalid snapshot_engine_version value: '$value'"
    return 0
  fi
  if [[ -n "${RELEASE_SNAPSHOT_ENGINE_VERSION_EXPECTED:-}" && "$value" != "$RELEASE_SNAPSHOT_ENGINE_VERSION_EXPECTED" ]]; then
    SNAPSHOT_ENGINE_VERSION="$value"
    SNAPSHOT_ENGINE_VERSION_SOURCE="$source"
    SNAPSHOT_ENGINE_VERSION_STATUS="mismatch"
    add_fail snapshot_engine_version "" "snapshot_engine_version=$value differs from expected $RELEASE_SNAPSHOT_ENGINE_VERSION_EXPECTED"
    return 0
  fi
  SNAPSHOT_ENGINE_VERSION="$value"
  SNAPSHOT_ENGINE_VERSION_SOURCE="$source"
  SNAPSHOT_ENGINE_VERSION_STATUS="ok"
  add_pass snapshot_engine_version "" "snapshot_engine_version=$value (source=$source; saved-state layout constant recorded in manifest.json; TAG still isolates weights/kit/config)"
}

# Atomically install a file via a temporary file in the destination directory.
# Args: $1 — source; $2 — destination; $3 — octal mode.
atomic_install_file() {
  local source="${1:?source required}"
  local destination="${2:?destination required}"
  local mode="${3:?mode required}"
  local directory temp_file

  directory="$(dirname -- "$destination")"
  mkdir -p -- "$directory" || return 1
  temp_file="$(mktemp "${directory}/.${destination##*/}.release.XXXXXX")" || return 1
  if ! cp -- "$source" "$temp_file"; then rm -f -- "$temp_file"; return 1; fi
  if ! chmod "$mode" -- "$temp_file"; then rm -f -- "$temp_file"; return 1; fi
  if ! mv -f -- "$temp_file" "$destination"; then rm -f -- "$temp_file"; return 1; fi
  return 0
}

# Confirm day/time/identity once an apply is about to start.
init_release_identity() {
  local suffix=0 candidate
  OPERATOR="${SUDO_USER:-$(id -un 2>/dev/null || echo root)}"
  HOSTNAME_SHORT="$(hostname 2>/dev/null || echo unknown)"
  STARTED_AT_UTC="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  candidate="$(date +%Y%m%d-%H%M%S)"
  RELEASE_TS="$candidate"
  while [[ -e "$BASE_DIR/state/releases/$RELEASE_TS" || -e "$BASE_DIR/logs/release-$RELEASE_TS.log" ]]; do
    suffix=$((suffix + 1))
    RELEASE_TS="${candidate}-${suffix}"
  done
  RELEASE_DIR="$BASE_DIR/state/releases/$RELEASE_TS"
  BACKUP_DIR="$RELEASE_DIR/backup"
}

# Interactive/non-interactive confirmation for --apply.
confirm_apply() {
  local answer=""
  (( ASSUME_YES == 1 )) && return 0
  if [[ ! -t 0 ]]; then
    say "RELEASE FAIL: --apply needs --yes when stdin is not a terminal"
    FINAL_ERRORS+=("--apply requires --yes in non-interactive mode")
    emit_json "FAIL"
    exit "$EXIT_FAIL"
  fi
  printf 'Apply route-a release %s to %s? Type YES to continue: ' "$RELEASE_TS" "$BASE_DIR" >&2
  read -r answer || true
  if [[ "$answer" != "YES" ]]; then
    say "RELEASE FAIL: confirmation declined; nothing changed"
    FINAL_ERRORS+=("confirmation declined")
    emit_json "FAIL"
    exit "$EXIT_FAIL"
  fi
  return 0
}

# Create parent dirs, log file and (if available) the release lock.
start_apply_logging() {
  mkdir -p "$BASE_DIR/logs" "$BASE_DIR/state" || return 1
  LOG_FILE="$BASE_DIR/logs/release-$RELEASE_TS.log"
  {
    printf 'RELEASE_LOG %s\n' "$RELEASE_TS"
    printf 'mode=%s engine_only=%s no_restart=%s payload=%s\n' "$(release_mode)" "$ENGINE_ONLY" "$NO_RESTART" "$PAYLOAD_DIR"
    printf 'PREFLIGHT %s (pass=%d warn=%d fail=%d)\n' "$PREFLIGHT_RESULT" "$COUNT_PASS" "$COUNT_WARN" "$COUNT_FAIL"
    local line
    for line in "${CHECK_LINES[@]}"; do printf '%s\n' "$line"; done
  } >> "$LOG_FILE" || return 1
  if command -v flock >/dev/null 2>&1; then
    exec 9>"$BASE_DIR/state/release.lock" || return 1
    if ! flock -n 9; then
      say "RELEASE FAIL: another release-route-a.sh is already running"
      FINAL_ERRORS+=("release lock busy")
      emit_json "FAIL"
      exit "$EXIT_FAIL"
    fi
  fi
  return 0
}

# Write SHA256SUMS for files below a backup directory.
# Args: $1 — backup directory.
write_backup_manifest() {
  local directory="$1"
  ( cd -- "$directory" && {
    find . -type f ! -name 'SHA256SUMS' -printf '%P\n' | LC_ALL=C sort | while IFS= read -r rel; do
      sha256sum -- "$rel"
    done
  } > "$directory/SHA256SUMS" )
}

# Verify SHA256SUMS inside a backup directory.
# Args: $1 — backup directory.
verify_backup_manifest() {
  local directory="$1"
  [[ -s "$directory/SHA256SUMS" ]] || return 1
  ( cd -- "$directory" && sha256sum -c --quiet SHA256SUMS )
}

# Back up route-a files, units, engine and existing manifest on rank0.
backup_rank0() {
  local item unit_file dir_name main_manifest="$BASE_DIR/state/deploy-manifest.sha256"

  mkdir -p "$BACKUP_DIR/files" "$BACKUP_DIR/units" "$BACKUP_DIR/engine" || return 1
  for item in "${ROUTE_A_ITEMS[@]}"; do
    if [[ -e "$BASE_DIR/$item" ]]; then
      cp -a -- "$BASE_DIR/$item" "$BACKUP_DIR/files/$item" || return 1
    fi
  done
  while IFS= read -r unit_file; do
    [[ -n "$unit_file" ]] || continue
    cp -a -- "$unit_file" "$BACKUP_DIR/units/$(basename -- "$unit_file")" || return 1
  done < <(find "$ETC_SYSTEMD_DIR" -maxdepth 1 -type f \( \
      -name 'dsv41-route-a*' -o -name 'dsv41-cost-sampler.*' \
      -o -name 'dsv41-prompt-cache-history.*' -o -name 'dsv41-storage-inventory.*' \
      -o -name 'dsv41-api-whitelist.*' -o -name 'dsv41-host-whitelist.*' \
      -o -name 'dsv41-ops-failure.*' -o -name 'dsv41-ops-health.*' \
    \) -print 2>/dev/null | LC_ALL=C sort)
  while IFS= read -r dir_name; do
    [[ -n "$dir_name" ]] || continue
    mkdir -p "$BACKUP_DIR/units/$(basename -- "$dir_name")" || return 1
    cp -a -- "$dir_name/." "$BACKUP_DIR/units/$(basename -- "$dir_name")/" || return 1
  done < <(find "$ETC_SYSTEMD_DIR" -maxdepth 1 -type d \( \
      -name 'dsv41-route-a*.service.d' -o -name 'dsv41-route-a*.timer.d' \
    \) -print 2>/dev/null | LC_ALL=C sort)
  if [[ -f "$main_manifest" ]]; then
    cp -a -- "$main_manifest" "$BACKUP_DIR/previous-deploy-manifest.sha256" || return 1
  fi
  [[ -d "$BASE_DIR/engine" ]] || return 1
  cp -a -- "$BASE_DIR/engine/." "$BACKUP_DIR/engine/" || return 1
  write_backup_manifest "$BACKUP_DIR" || return 1
  verify_backup_manifest "$BACKUP_DIR" || return 1

  local rel expected actual
  for rel in "${ENGINE_ARTIFACTS[@]}"; do
    expected="${CURRENT_ENGINE_HASH["rank0:$rel"]:-}"
    [[ -n "$expected" ]] || continue
    actual="$(sha256sum -- "$BACKUP_DIR/engine/$rel" 2>/dev/null | awk '{print $1}')" || return 1
    [[ "$actual" == "$expected" ]] || return 1
  done
  return 0
}

# Back up the current engine on one worker and verify SHA256SUMS + key artifact hashes.
# Args: $1 — rank1..rank3.
backup_worker_engine() {
  local node="$1"
  local q_base q_ts q_native q_lanes q_grammar cmd output
  q_base="$(printf '%q' "$BASE_DIR")"
  q_ts="$(printf '%q' "$RELEASE_TS")"
  q_native="${CURRENT_ENGINE_HASH["$node:native/bin/tensorfold-native"]:-}"
  q_lanes="${CURRENT_ENGINE_HASH["$node:bin/tf-dsv41-lanes"]:-}"
  q_grammar="${CURRENT_ENGINE_HASH["$node:lib/libtfgrammar.so"]:-}"

  cmd="$(cat <<EOF
set -euo pipefail
base=$q_base
ts=$q_ts
backup="\$base/state/releases/\$ts/backup"
mkdir -p "\$backup/engine"
cp -a -- "\$base/engine/." "\$backup/engine/"
( cd "\$backup" && { find . -type f ! -name 'SHA256SUMS' -printf '%P\\n' | LC_ALL=C sort | while IFS= read -r rel; do sha256sum -- "\$rel"; done; } > SHA256SUMS )
( cd "\$backup" && sha256sum -c --quiet SHA256SUMS )
check_key() {
  local rel="\$1" expected="\$2" actual
  [[ -n "\$expected" ]] || return 0
  actual="\$(sha256sum -- "\$backup/engine/\$rel" 2>/dev/null | awk '{print \$1}')"
  [[ "\$actual" == "\$expected" ]] || { echo "backup key mismatch: \$rel" >&2; exit 1; }
}
check_key 'native/bin/tensorfold-native' '$q_native'
check_key 'bin/tf-dsv41-lanes' '$q_lanes'
check_key 'lib/libtfgrammar.so' '$q_grammar'
echo WORKER_BACKUP_OK
EOF
)"
  if ! output="$(run_node_cmd "$node" "$cmd" 2>&1)"; then
    say "backup failed on $node: $(sanitize_detail "$output")"
    return 1
  fi
  [[ "$output" == *WORKER_BACKUP_OK* ]]
}

# Back up current route-a files/units/engine on rank0 and engine on all 3 workers.
backup_all() {
  say "backup: writing $BACKUP_DIR (rank0 files/units/engine + 3 worker engines with SHA256SUMS)"
  if ! backup_rank0; then
    say "backup failed on rank0"
    return 1
  fi
  local node
  for node in rank1 rank2 rank3; do
    if ! backup_worker_engine "$node"; then
      return 1
    fi
  done
  say "backup: verified SHA256SUMS and engine hashes on rank0 + rank1..rank3"
  return 0
}

# Install route-a files and systemd units atomically on rank0.
install_route_a_files() {
  local route_a="$PAYLOAD_DIR/route-a"
  local item source file rel mode unit_file unit_name units_installed=0
  local new_list="" destination

  if [[ -n "${RELEASE_DIR:-}" ]]; then
    mkdir -p "$RELEASE_DIR" || return 1
    new_list="$RELEASE_DIR/installed-new-files.txt"
    : > "$new_list" || return 1
  fi

  for item in "${ROUTE_A_ITEMS[@]}"; do
    source="$route_a/$item"
    if [[ -d "$source" ]]; then
      while IFS= read -r file; do
        [[ -n "$file" ]] || continue
        rel="${file#"$source"/}"
        case "$rel" in
          .*|*/.git/*|*/.mimosa/*) continue ;;
        esac
        is_non_release_artifact "$rel" && continue
        destination="$BASE_DIR/$item/$rel"
        if [[ -n "$new_list" && ! -e "$destination" && ! -L "$destination" ]]; then
          printf 'file:%s/%s\n' "$item" "$rel" >> "$new_list" || return 1
        fi
        mode="$(file_mode_for "$file")"
        if ! atomic_install_file "$file" "$destination" "$mode"; then
          say "install failed: $item/$rel"
          return 1
        fi
      done < <(find "$source" -type f -print | LC_ALL=C sort)
    elif [[ -f "$source" ]]; then
      destination="$BASE_DIR/$item"
      if [[ -n "$new_list" && ! -e "$destination" && ! -L "$destination" ]]; then
        printf 'file:%s\n' "$item" >> "$new_list" || return 1
      fi
      mode="$(file_mode_for "$source")"
      if ! atomic_install_file "$source" "$destination" "$mode"; then
        say "install failed: $item"
        return 1
      fi
    else
      say "install failed: payload item missing: $item"
      return 1
    fi
  done

  mkdir -p "$ETC_SYSTEMD_DIR" || return 1
  while IFS= read -r unit_file; do
    [[ -n "$unit_file" ]] || continue
    unit_name="$(basename -- "$unit_file")"
    destination="$ETC_SYSTEMD_DIR/$unit_name"
    if [[ -n "$new_list" && ! -e "$destination" && ! -L "$destination" ]]; then
      printf 'unit:%s\n' "$unit_name" >> "$new_list" || return 1
    fi
    if ! atomic_install_file "$unit_file" "$destination" 0644; then
      say "unit install failed: $unit_name"
      return 1
    fi
    units_installed=$((units_installed + 1))
  done < <(find "$route_a/systemd" -maxdepth 1 -type f \( -name '*.service' -o -name '*.timer' \) -print | LC_ALL=C sort)
  if (( units_installed == 0 )); then
    say "install failed: payload contains no systemd units"
    return 1
  fi
  if ! "$SYSTEMCTL_BIN" daemon-reload; then
    say "systemctl daemon-reload failed"
    return 1
  fi
  return 0
}

# Verify every installed route-a file and unit matches its payload sha256.
verify_installed_route_a() {
  local route_a="$PAYLOAD_DIR/route-a"
  local item source file rel destination expected actual checked=0
  local -a bad=()

  for item in "${ROUTE_A_ITEMS[@]}"; do
    source="$route_a/$item"
    if [[ -d "$source" ]]; then
      while IFS= read -r file; do
        [[ -n "$file" ]] || continue
        rel="${file#"$source"/}"
        case "$rel" in .*|*/.git/*|*/.mimosa/*) continue ;; esac
        is_non_release_artifact "$rel" && continue
        destination="$BASE_DIR/$item/$rel"
        [[ -f "$destination" ]] || { bad+=("missing $item/$rel"); continue; }
        expected="$(sha256sum -- "$file" | awk '{print $1}')"
        actual="$(sha256sum -- "$destination" 2>/dev/null | awk '{print $1}')" || actual=""
        [[ "$actual" == "$expected" ]] || bad+=("mismatch $item/$rel")
        checked=$((checked + 1))
      done < <(find "$source" -type f -print | LC_ALL=C sort)
    elif [[ -f "$source" ]]; then
      destination="$BASE_DIR/$item"
      [[ -f "$destination" ]] || { bad+=("missing $item"); continue; }
      expected="$(sha256sum -- "$source" | awk '{print $1}')"
      actual="$(sha256sum -- "$destination" 2>/dev/null | awk '{print $1}')" || actual=""
      [[ "$actual" == "$expected" ]] || bad+=("mismatch $item")
      checked=$((checked + 1))
    fi
  done
  while IFS= read -r file; do
    [[ -n "$file" ]] || continue
    rel="$(basename -- "$file")"
    destination="$ETC_SYSTEMD_DIR/$rel"
    [[ -f "$destination" ]] || { bad+=("missing unit $rel"); continue; }
    expected="$(sha256sum -- "$file" | awk '{print $1}')"
    actual="$(sha256sum -- "$destination" 2>/dev/null | awk '{print $1}')" || actual=""
    [[ "$actual" == "$expected" ]] || bad+=("mismatch unit $rel")
    checked=$((checked + 1))
  done < <(find "$route_a/systemd" -maxdepth 1 -type f \( -name '*.service' -o -name '*.timer' \) -print | LC_ALL=C sort)

  if (( ${#bad[@]} > 0 )); then
    add_fail install_files rank0 "installed files differ from payload: ${bad[*]}"
    return 1
  fi
  add_pass install_files rank0 "${checked} files/units installed atomically and verified against payload sha256"
  return 0
}

# Install payload engine on rank0 (mktemp staging dir, hash verify, atomic swap).
install_engine_rank0() {
  local engine_dir="$PAYLOAD_DIR/engine"
  local incoming old rel expected actual
  local -a bad=()

  incoming="$(mktemp -d "${BASE_DIR}/.engine.incoming.XXXXXX")" || return 1
  if ! tar -C "$engine_dir" -cf - . | tar -C "$incoming" -xf -; then
    rm -rf -- "$incoming"
    say "engine install failed on rank0: tar copy failed"
    return 1
  fi
  local staged_manifest
  staged_manifest="$(engine_manifest_sha256_dir "$incoming" 2>/dev/null || true)"
  if [[ -z "${PAYLOAD_ENGINE_MANIFEST_SHA256:-}" || "$staged_manifest" != "$PAYLOAD_ENGINE_MANIFEST_SHA256" ]]; then
    rm -rf -- "$incoming"
    say "engine install failed on rank0: staged manifest mismatch (${staged_manifest:-error} != ${PAYLOAD_ENGINE_MANIFEST_SHA256:-missing})"
    return 1
  fi
  for rel in "${ENGINE_ARTIFACTS[@]}"; do
    expected="${PAYLOAD_ENGINE_HASH[$rel]:-}"
    actual="$(sha256sum -- "$incoming/$rel" 2>/dev/null | awk '{print $1}')" || actual=""
    [[ -n "$expected" && "$actual" == "$expected" ]] || bad+=("$rel")
  done
  if (( ${#bad[@]} > 0 )); then
    rm -rf -- "$incoming"
    say "engine install failed on rank0: staged hash mismatch: ${bad[*]}"
    return 1
  fi
  find "$incoming" -type f -exec chmod 0755 {} + || { rm -rf -- "$incoming"; return 1; }
  find "$incoming" -type d -exec chmod 0755 {} + || { rm -rf -- "$incoming"; return 1; }

  old="$BASE_DIR/engine.previous.$RELEASE_TS"
  [[ ! -e "$old" ]] || { rm -rf -- "$incoming"; say "engine install failed: $old already exists"; return 1; }
  if [[ -d "$BASE_DIR/engine" ]]; then
    if ! mv -- "$BASE_DIR/engine" "$old"; then rm -rf -- "$incoming"; return 1; fi
  fi
  if ! mv -- "$incoming" "$BASE_DIR/engine"; then
    [[ ! -d "$old" ]] || mv -- "$old" "$BASE_DIR/engine" || true
    rm -rf -- "$incoming"
    say "engine install failed on rank0: atomic swap failed"
    return 1
  fi
  return 0
}

# Install payload engine on one worker via tar stream over ssh with hash verification.
# Args: $1 — rank1..rank3.
install_engine_worker() {
  local node="$1"
  local engine_dir="$PAYLOAD_DIR/engine"
  local q_base q_ts q_manifest q_native q_lanes q_grammar cmd output

  q_base="$(printf '%q' "$BASE_DIR")"
  q_ts="$(printf '%q' "$RELEASE_TS")"
  q_manifest="${PAYLOAD_ENGINE_MANIFEST_SHA256:-}"
  q_native="${PAYLOAD_ENGINE_HASH[native/bin/tensorfold-native]:-}"
  q_lanes="${PAYLOAD_ENGINE_HASH[bin/tf-dsv41-lanes]:-}"
  q_grammar="${PAYLOAD_ENGINE_HASH[lib/libtfgrammar.so]:-}"

  cmd="$(cat <<EOF
set -euo pipefail
base=$q_base
ts=$q_ts
expected_manifest=$q_manifest
incoming="\$(mktemp -d "\$base/.engine.incoming.XXXXXX")"
cleanup() { [[ -z "\${incoming:-}" ]] || rm -rf -- "\$incoming"; }
trap cleanup EXIT
tar -C "\$incoming" -xf -
manifest_sha() {
  local dir="\$1" rel h
  (
    set -o pipefail
    cd "\$dir" || exit 1
    find . -type f -printf '%P\\n' | LC_ALL=C sort | while IFS= read -r rel; do
      [[ -n "\$rel" ]] || continue
      h="\$(sha256sum -- "\$rel" 2>/dev/null | awk '{print \$1}')"
      [[ -n "\$h" ]] || exit 1
      printf '%s  %s\\n' "\$h" "\$rel"
    done | sha256sum | awk '{print \$1}'
  )
}
actual_manifest="\$(manifest_sha "\$incoming")" || { echo "staged manifest hash failed" >&2; exit 1; }
[[ -n "\$expected_manifest" && "\$actual_manifest" == "\$expected_manifest" ]] || { echo "staged manifest mismatch: \${actual_manifest:-error} != \${expected_manifest:-missing}" >&2; exit 1; }
check_key() {
  local rel="\$1" expected="\$2" actual
  [[ -n "\$expected" ]] || { echo "missing expected hash for \$rel" >&2; exit 1; }
  actual="\$(sha256sum -- "\$incoming/\$rel" 2>/dev/null | awk '{print \$1}')"
  [[ "\$actual" == "\$expected" ]] || { echo "staged hash mismatch: \$rel" >&2; exit 1; }
}
check_key 'native/bin/tensorfold-native' '$q_native'
check_key 'bin/tf-dsv41-lanes' '$q_lanes'
check_key 'lib/libtfgrammar.so' '$q_grammar'
find "\$incoming" -type f -exec chmod 0755 {} +
find "\$incoming" -type d -exec chmod 0755 {} +
old="\$base/engine.previous.\$ts"
[[ ! -e "\$old" ]] || { echo "previous engine dir exists: \$old" >&2; exit 1; }
if [[ -d "\$base/engine" ]]; then mv -- "\$base/engine" "\$old"; fi
if ! mv -- "\$incoming" "\$base/engine"; then
  [[ ! -d "\$old" ]] || mv -- "\$old" "\$base/engine" || true
  echo "engine swap failed" >&2
  exit 1
fi
incoming=""
echo ENGINE_INSTALL_OK
EOF
)"
  if ! output="$(tar -C "$engine_dir" -cf - . | run_node_cmd "$node" "$cmd" 2>&1)"; then
    say "engine install failed on $node: $(sanitize_detail "$output")"
    return 1
  fi
  if [[ "$output" != *ENGINE_INSTALL_OK* ]]; then
    say "engine install failed on $node: incomplete output $(sanitize_detail "$output")"
    return 1
  fi
  return 0
}

# Install engine on rank0 + all workers.
install_engine_all() {
  local node
  if ! install_engine_rank0; then
    return 1
  fi
  for node in rank1 rank2 rank3; do
    if ! install_engine_worker "$node"; then
      return 1
    fi
  done
  return 0
}

# Re-read engine artifacts on all 4 nodes and assert equality with payload hashes.
verify_engine_cluster_matches_payload() {
  local node index rel key value expected manifest_expected
  local -a bad=()
  manifest_expected="${PAYLOAD_ENGINE_MANIFEST_SHA256:-}"

  if [[ -z "$manifest_expected" ]]; then
    add_fail engine_postinstall "" "payload engine manifest digest missing; cannot verify full engine distribution"
    return 1
  fi
  for node in rank0 rank1 rank2 rank3; do
    if ! collect_node_facts "$node"; then
      bad+=("$node probe failed: $(fact "$node" PROBE_ERROR)")
      continue
    fi
    for index in "${!ENGINE_ARTIFACTS[@]}"; do
      rel="${ENGINE_ARTIFACTS[$index]}"
      key="${ENGINE_FACT_KEYS[$index]}"
      value="$(fact "$node" "$key")"
      expected="${PAYLOAD_ENGINE_HASH[$rel]:-}"
      if [[ "$value" != "ok:$expected" ]]; then
        bad+=("$node $rel='$value' expected ok:${expected:0:12}")
      fi
    done
    value="$(fact "$node" ENGINE_MANIFEST_SHA)"
    if [[ "$value" != "$manifest_expected" ]]; then
      bad+=("$node engine_manifest='${value:-missing}' expected ${manifest_expected:0:12}")
    fi
  done
  if (( ${#bad[@]} > 0 )); then
    add_fail engine_postinstall "" "post-install engine manifest/hash verification failed: ${bad[*]}"
    return 1
  fi
  add_pass engine_postinstall "" "4 nodes full engine file manifest matches payload (${manifest_expected:0:12}); key artifacts native=${PAYLOAD_ENGINE_HASH[native/bin/tensorfold-native]:0:12} lanes=${PAYLOAD_ENGINE_HASH[bin/tf-dsv41-lanes]:0:12} lib=${PAYLOAD_ENGINE_HASH[lib/libtfgrammar.so]:0:12}"
  return 0
}

# Stop the recovery timer before switching (remember previous state for rollback).
stop_recovery_timer() {
  local timer_path="$ETC_SYSTEMD_DIR/dsv41-route-a-recovery.timer"
  PREVIOUS_RECOVERY_TIMER_ENABLED=0
  PREVIOUS_RECOVERY_TIMER_ACTIVE=0
  if [[ -f "$timer_path" ]]; then
    if "$SYSTEMCTL_BIN" is-enabled dsv41-route-a-recovery.timer >/dev/null 2>&1; then
      PREVIOUS_RECOVERY_TIMER_ENABLED=1
    fi
    if "$SYSTEMCTL_BIN" is-active dsv41-route-a-recovery.timer >/dev/null 2>&1; then
      PREVIOUS_RECOVERY_TIMER_ACTIVE=1
    fi
    if ! "$SYSTEMCTL_BIN" stop dsv41-route-a-recovery.timer >/dev/null 2>&1; then
      say "WARN: could not stop dsv41-route-a-recovery.timer (continuing)"
    fi
  fi
  return 0
}

# Stop dsv41-route-a.service (ExecStop runs the installed stop.sh).
stop_route_a_service() {
  if "$SYSTEMCTL_BIN" stop dsv41-route-a.service; then
    return 0
  fi
  say "systemctl stop dsv41-route-a.service failed; invoking installed stop.sh directly"
  if [[ -x "$BASE_DIR/stop.sh" ]]; then
    "$BASE_DIR/stop.sh" || return 1
    return 0
  fi
  return 1
}

# HTTP status for /health (no auth, never prints body).
http_status_health() {
  local code
  code="$("$CURL_BIN" -s -o /dev/null -w '%{http_code}' --max-time 5 \
    "http://127.0.0.1:${CFG[PORT]:-8888}/health" 2>/dev/null || true)"
  [[ "$code" =~ ^[0-9]{3}$ ]] || code="000"
  printf '%s\n' "$code"
}

# HTTP status for Bearer /v1/models; key is read in-process and sent via --config stdin.
http_status_models() {
  local key code
  if [[ ! -r "$RUN_KEY_FILE" ]]; then
    printf '000\n'
    return 0
  fi
  key="$(cat -- "$RUN_KEY_FILE" 2>/dev/null || true)"
  if [[ -z "$key" ]]; then
    printf '000\n'
    return 0
  fi
  code="$(printf 'header = "Authorization: Bearer %s"\n' "$key" | \
    "$CURL_BIN" -s -o /dev/null -w '%{http_code}' --max-time 10 -K - \
      "http://127.0.0.1:${CFG[PORT]:-8888}/v1/models" 2>/dev/null || true)"
  [[ "$code" =~ ^[0-9]{3}$ ]] || code="000"
  printf '%s\n' "$code"
}

# True when rank0's container reports Running=true.
container_running_local() {
  [[ "$("$DOCKER_BIN" inspect -f '{{.State.Running}}' "${CFG[CONTAINER_NAME]}" 2>/dev/null || true)" == "true" ]]
}

# True when all four containers report Running=true.
containers_running_all() {
  local node target container_q
  container_running_local || return 1
  container_q="$(printf '%q' "${CFG[CONTAINER_NAME]}")"
  for node in rank1 rank2 rank3; do
    target="$(node_target "$node")" || return 1
    [[ -n "$target" ]] || return 1
    [[ "$("$SSH_BIN" -o BatchMode=yes -o ConnectTimeout=10 -o StrictHostKeyChecking=accept-new \
        "$target" "docker inspect -f '{{.State.Running}}' $container_q" 2>/dev/null || true)" == "true" ]] || return 1
  done
  return 0
}

# Compact per-node container state summary for timeout diagnostics.
containers_running_summary() {
  local node target container_q summary="rank0=$([[ "$(container_running_local)" == 1 ]] && echo true || echo false)" state
  container_q="$(printf '%q' "${CFG[CONTAINER_NAME]}")"
  for node in rank1 rank2 rank3; do
    target="$(node_target "$node")" || { summary+=" $node=notarget"; continue; }
    state="$("$SSH_BIN" -o BatchMode=yes -o ConnectTimeout=10 -o StrictHostKeyChecking=accept-new \
      "$target" "docker inspect -f '{{.State.Running}}' $container_q" 2>/dev/null || true)"
    summary+=" $node=${state:-unknown}"
  done
  printf '%s\n' "$summary"
}

# Poll service state, /health, Bearer /v1/models and 4 containers until ready.
# Args: $1 — timeout seconds; $2 — label.
poll_ready() {
  local timeout="$1" label="$2"
  local poll="${RELEASE_POLL_SECONDS:-$DEFAULT_POLL_SECONDS}"
  local start=$SECONDS deadline state health models
  deadline=$((SECONDS + timeout))
  state=""; health=""; models=""
  while (( SECONDS < deadline )); do
    state="$("$SYSTEMCTL_BIN" is-active dsv41-route-a.service 2>/dev/null || true)"
    state="$(printf '%s' "$state" | tr -d '[:space:]')"
    if [[ "$state" == "failed" ]]; then
      say "${label}: service state=failed"
      return 1
    fi
    health="$(http_status_health)"
    models="$(http_status_models)"
    if [[ "$state" == "active" && "$health" == "200" && "$models" == "200" ]] && containers_running_all; then
      local fatal_lines fatal_nodes="" node target
      fatal_lines="$("$DOCKER_BIN" logs --since 5m "${CFG[CONTAINER_NAME]}" 2>&1 | grep -iE "$FATAL_LOG_GREP_RE" | grep -viE "$FATAL_LOG_EXCLUDE_RE" | tail -n 3 || true)"
      [[ -z "$fatal_lines" ]] || fatal_nodes="rank0"
      for node in rank1 rank2 rank3; do
        target="$(node_target "$node" 2>/dev/null || true)"
        [[ -n "$target" ]] || continue
        local remote_fatal
        remote_fatal="$("$SSH_BIN" -o BatchMode=yes -o ConnectTimeout=10 -o StrictHostKeyChecking=accept-new \
          "$target" "docker logs --since 5m ${CFG[CONTAINER_NAME]} 2>&1 | grep -iE '$FATAL_LOG_GREP_RE' | grep -viE '$FATAL_LOG_EXCLUDE_RE' | tail -n 3" 2>/dev/null || true)"
        if [[ -n "$remote_fatal" ]]; then
          fatal_lines="${fatal_lines:+$fatal_lines$'\n'}$remote_fatal"
          fatal_nodes="${fatal_nodes:+$fatal_nodes,}$node"
        fi
      done
      if [[ -n "$fatal_lines" ]]; then
        say "${label}: recent fatal/panic log lines on ${fatal_nodes}: $(printf '%s' "$fatal_lines" | tr '\n' '|' | cut -c1-240)"
        return 1
      fi
      say "${label}: ready after $((SECONDS - start))s (service=active, /health=200, /v1/models=200, 4 containers Running, no fatal logs)"
      return 0
    fi
    sleep "$poll"
  done
  say "${label}: timeout after ${timeout}s (state=${state:-unknown}, /health=${health}, /v1/models=${models}, containers: $(containers_running_summary))"
  return 1
}

# Start dsv41-route-a.service without blocking; poll_ready verifies readiness.
start_route_a_service() {
  if ! "$SYSTEMCTL_BIN" start --no-block dsv41-route-a.service; then
    say "systemctl start --no-block dsv41-route-a.service failed"
    return 1
  fi
  return 0
}

# Restore rank0 files and units from the release backup.
restore_rank0_files() {
  local item file rel mode unit_file
  [[ -d "$BACKUP_DIR/files" ]] || return 1
  for item in "${ROUTE_A_ITEMS[@]}"; do
    if [[ -d "$BACKUP_DIR/files/$item" ]]; then
      while IFS= read -r file; do
        [[ -n "$file" ]] || continue
        rel="${file#"$BACKUP_DIR/files/$item"/}"
        mode="$(stat -c %a -- "$file" 2>/dev/null || echo 644)"
        atomic_install_file "$file" "$BASE_DIR/$item/$rel" "$mode" || return 1
      done < <(find "$BACKUP_DIR/files/$item" -type f -print | LC_ALL=C sort)
    elif [[ -f "$BACKUP_DIR/files/$item" ]]; then
      mode="$(stat -c %a -- "$BACKUP_DIR/files/$item" 2>/dev/null || echo 644)"
      atomic_install_file "$BACKUP_DIR/files/$item" "$BASE_DIR/$item" "$mode" || return 1
    fi
  done
  if [[ -d "$BACKUP_DIR/units" ]]; then
    while IFS= read -r unit_file; do
      [[ -n "$unit_file" ]] || continue
      rel="${unit_file#"$BACKUP_DIR/units"/}"
      mkdir -p "$(dirname -- "$ETC_SYSTEMD_DIR/$rel")" || return 1
      atomic_install_file "$unit_file" "$ETC_SYSTEMD_DIR/$rel" 0644 || return 1
    done < <(find "$BACKUP_DIR/units" -type f -print | LC_ALL=C sort)
  fi
  local new_list="${RELEASE_DIR:+$RELEASE_DIR/installed-new-files.txt}"
  if [[ -n "$new_list" && -f "$new_list" ]]; then
    local entry kind rel destination
    while IFS= read -r entry; do
      [[ -n "$entry" ]] || continue
      kind="${entry%%:*}"
      rel="${entry#*:}"
      case "$kind" in
        file)
          destination="$BASE_DIR/$rel"
          # Only move files this release added (absent from old backup, regular file now).
          if [[ ! -e "$BACKUP_DIR/files/$rel" && ! -L "$BACKUP_DIR/files/$rel" && -f "$destination" && ! -L "$destination" ]]; then
            mkdir -p "$BACKUP_DIR/failed-new/$(dirname -- "$rel")" || return 1
            mv -- "$destination" "$BACKUP_DIR/failed-new/$rel" || return 1
            say "ROLLBACK: moved newly installed file aside: $rel -> $BACKUP_DIR/failed-new/$rel"
          fi
          ;;
        unit)
          destination="$ETC_SYSTEMD_DIR/$rel"
          if [[ ! -e "$BACKUP_DIR/units/$rel" && ! -L "$BACKUP_DIR/units/$rel" && -f "$destination" && ! -L "$destination" ]]; then
            mkdir -p "$BACKUP_DIR/failed-new/units" || return 1
            mv -- "$destination" "$BACKUP_DIR/failed-new/units/$rel" || return 1
            say "ROLLBACK: moved newly installed unit aside: $rel -> $BACKUP_DIR/failed-new/units/$rel"
          fi
          ;;
      esac
    done < "$new_list"
  fi
  local main_manifest="$BASE_DIR/state/deploy-manifest.sha256"
  local failed_manifest="$BASE_DIR/state/deploy-manifest.failed.$RELEASE_TS"
  if [[ -f "$BACKUP_DIR/previous-deploy-manifest.sha256" ]]; then
    mkdir -p "$BASE_DIR/state" || return 1
    atomic_install_file "$BACKUP_DIR/previous-deploy-manifest.sha256" "$main_manifest" 0644 || return 1
  elif [[ -f "$main_manifest" ]]; then
    # No prior manifest existed before this release; keep the failed manifest aside (never delete).
    [[ ! -e "$failed_manifest" ]] || return 1
    mv -- "$main_manifest" "$failed_manifest" || return 1
  fi
  "$SYSTEMCTL_BIN" daemon-reload || return 1
  return 0
}

# Restore rank0 engine from backup (keep failed/new engine aside, never delete).
restore_rank0_engine() {
  local failed_dir="$BASE_DIR/engine.failed.$RELEASE_TS" rel expected actual
  if [[ -d "$BASE_DIR/engine" && ! -e "$failed_dir" ]]; then
    mv -- "$BASE_DIR/engine" "$failed_dir" || return 1
  fi
  if [[ -d "$BACKUP_DIR/engine" ]]; then
    cp -a -- "$BACKUP_DIR/engine" "$BASE_DIR/engine" || return 1
  else
    return 1
  fi
  for rel in "${ENGINE_ARTIFACTS[@]}"; do
    expected="${CURRENT_ENGINE_HASH["rank0:$rel"]:-}"
    [[ -n "$expected" ]] || continue
    actual="$(sha256sum -- "$BASE_DIR/engine/$rel" 2>/dev/null | awk '{print $1}')" || return 1
    [[ "$actual" == "$expected" ]] || return 1
  done
  return 0
}

# Restore one worker's engine from its release backup.
# Args: $1 — rank1..rank3.
restore_worker_engine() {
  local node="$1"
  local q_base q_ts q_native q_lanes q_grammar cmd output

  q_base="$(printf '%q' "$BASE_DIR")"
  q_ts="$(printf '%q' "$RELEASE_TS")"
  q_native="${CURRENT_ENGINE_HASH["$node:native/bin/tensorfold-native"]:-}"
  q_lanes="${CURRENT_ENGINE_HASH["$node:bin/tf-dsv41-lanes"]:-}"
  q_grammar="${CURRENT_ENGINE_HASH["$node:lib/libtfgrammar.so"]:-}"

  cmd="$(cat <<EOF
set -euo pipefail
base=$q_base
ts=$q_ts
backup="\$base/state/releases/\$ts/backup/engine"
failed="\$base/engine.failed.\$ts"
[[ -d "\$backup" ]] || { echo "rollback engine backup missing" >&2; exit 1; }
if [[ -d "\$base/engine" && ! -e "\$failed" ]]; then mv -- "\$base/engine" "\$failed"; fi
cp -a -- "\$backup" "\$base/engine"
check_key() {
  local rel="\$1" expected="\$2" actual
  [[ -n "\$expected" ]] || return 0
  actual="\$(sha256sum -- "\$base/engine/\$rel" 2>/dev/null | awk '{print \$1}')"
  [[ "\$actual" == "\$expected" ]] || { echo "restored hash mismatch: \$rel" >&2; exit 1; }
}
check_key 'native/bin/tensorfold-native' '$q_native'
check_key 'bin/tf-dsv41-lanes' '$q_lanes'
check_key 'lib/libtfgrammar.so' '$q_grammar'
echo WORKER_RESTORE_OK
EOF
)"
  if ! output="$(run_node_cmd "$node" "$cmd" 2>&1)"; then
    say "rollback engine restore failed on $node: $(sanitize_detail "$output")"
    return 1
  fi
  [[ "$output" == *WORKER_RESTORE_OK* ]]
}

# Restore backups after a failed switch and try to bring the previous route-a back.
# Args: $1 — failure reason.
rollback_after_failure() {
  local reason="$1" node
  local rollback_ok=1

  say "ROLLBACK: switch failed ($reason); restoring backups from $BACKUP_DIR"
  if ! restore_rank0_files; then
    say "ROLLBACK: rank0 file/unit restore FAILED"
    rollback_ok=0
  fi
  if ! restore_rank0_engine; then
    say "ROLLBACK: rank0 engine restore FAILED"
    rollback_ok=0
  fi
  for node in rank1 rank2 rank3; do
    if ! restore_worker_engine "$node"; then
      rollback_ok=0
    fi
  done
  "$SYSTEMCTL_BIN" daemon-reload >/dev/null 2>&1 || true

  if (( PREVIOUS_RECOVERY_TIMER_ACTIVE == 1 || PREVIOUS_RECOVERY_TIMER_ENABLED == 1 )); then
    "$SYSTEMCTL_BIN" enable --now dsv41-route-a-recovery.timer >/dev/null 2>&1 || \
      "$SYSTEMCTL_BIN" restart dsv41-route-a-recovery.timer >/dev/null 2>&1 || true
  fi

  if (( rollback_ok == 1 )) && start_route_a_service; then
    if poll_ready "${RELEASE_ROLLBACK_TIMEOUT:-$DEFAULT_ROLLBACK_TIMEOUT}" "ROLLBACK previous route-a"; then
      say "ROLLBACK: previous route-a deployment restored and healthy"
      return 0
    fi
  fi

  say "ROLLBACK: previous route-a did not become healthy; invoking $BASE_DIR/rollback.sh (original 1214-Uncensored fallback)"
  if [[ -x "$BASE_DIR/rollback.sh" ]]; then
    if "$BASE_DIR/rollback.sh"; then
      say "ROLLBACK: rollback.sh completed"
    else
      say "ROLLBACK: rollback.sh exited non-zero"
    fi
  else
    say "ROLLBACK: $BASE_DIR/rollback.sh missing or not executable"
  fi
  return 1
}

# Move installed files that are not part of the payload allowlist (external
# scripts such as refusal probes, stale bytecode, *.bak.*) into backup/pruned.
# Moves only (never deletes); restorable from backup/pruned or backup/files.
prune_non_payload_files() {
  local route_a="$PAYLOAD_DIR/route-a"
  local item source file rel dest path
  local -A allowed=()

  while IFS= read -r path; do
    [[ -n "$path" ]] || continue
    case "$path" in
      "$BASE_DIR"/*) allowed["${path#"$BASE_DIR"/}"]=1 ;;
    esac
  done < <(payload_route_a_paths)
  mkdir -p "$BACKUP_DIR/pruned" || return 1
  for item in "${ROUTE_A_ITEMS[@]}"; do
    if [[ -d "$BASE_DIR/$item" ]]; then
      while IFS= read -r file; do
        [[ -n "$file" ]] || continue
        rel="${file#"$BASE_DIR"/}"
        if [[ -z "${allowed[$rel]+x}" ]]; then
          dest="$BACKUP_DIR/pruned/$rel"
          mkdir -p "$(dirname -- "$dest")" || return 1
          mv -- "$file" "$dest" || return 1
          say "prune: moved non-payload file $rel -> $dest"
        fi
      done < <(find "$BASE_DIR/$item" -type f -print | LC_ALL=C sort)
    elif [[ -f "$BASE_DIR/$item" ]]; then
      rel="$item"
      if [[ -z "${allowed[$rel]+x}" ]]; then
        dest="$BACKUP_DIR/pruned/$rel"
        mkdir -p "$(dirname -- "$dest")" || return 1
        mv -- "$BASE_DIR/$item" "$dest" || return 1
        say "prune: moved non-payload file $rel -> $dest"
      fi
    fi
  done
  return 0
}

# Build state/deploy-manifest.sha256 from the payload allowlist (route-a files
# excluding non-release artifacts, engine files, installed systemd units).
# External files under BASE are never absorbed into the manifest.
build_deploy_manifest() {
  local manifest="$BASE_DIR/state/deploy-manifest.sha256"
  local temp hash path
  local -a paths=()
  local -A seen=()

  DEPLOY_MANIFEST_PATH="$manifest"
  while IFS= read -r path; do
    [[ -n "$path" ]] || continue
    if [[ ! -f "$path" ]]; then
      if (( ENGINE_ONLY == 1 )); then
        continue
      fi
      say "manifest: managed payload path missing after install: $path"
      return 1
    fi
    paths+=("$path")
  done < <(payload_managed_paths)

  mkdir -p "$BASE_DIR/state" || return 1
  temp="$(mktemp "${BASE_DIR}/state/.deploy-manifest.XXXXXX")" || return 1
  : > "$temp" || { rm -f -- "$temp"; return 1; }
  for path in "${paths[@]}"; do
    [[ -n "$path" ]] || continue
    if [[ -n "${seen[$path]+x}" ]]; then continue; fi
    seen["$path"]=1
    if ! hash="$(sha256sum -- "$path" 2>/dev/null | awk '{print $1}')"; then
      rm -f -- "$temp"
      return 1
    fi
    [[ -n "$hash" ]] || { rm -f -- "$temp"; return 1; }
    printf '%s  %s\n' "$hash" "$path" >> "$temp" || { rm -f -- "$temp"; return 1; }
  done
  if [[ ! -s "$temp" ]]; then
    rm -f -- "$temp"
    return 1
  fi
  if ! mv -f -- "$temp" "$manifest"; then
    rm -f -- "$temp"
    return 1
  fi
  DEPLOY_MANIFEST_PATH="$manifest"
  return 0
}

# Write state/releases/<ts>/manifest.json (no secrets; never includes API key values).
# Args: $1 — mode label.
write_release_manifest_json() {
  local mode="$1"
  local json_file="$RELEASE_DIR/manifest.json"
  local temp item file rel hash unit_file unit_name
  local patch_file="${PAYLOAD_PATCH_FILE:-$PAYLOAD_DIR/route-a-poc.patch}"
  local patch_status="missing" patch_sha=""
  local -a file_entries=()
  local -a unit_entries=()
  local first=1

  [[ -f "$patch_file" ]] || patch_file="$PAYLOAD_DIR/route-a/route-a-poc.patch"
  if [[ -f "$patch_file" && ! -L "$patch_file" ]]; then
    patch_status="present"
    patch_sha="$(sha256sum -- "$patch_file" 2>/dev/null | awk '{print $1}')" || return 1
  fi

  mkdir -p "$RELEASE_DIR" || return 1
  while IFS= read -r file; do
    [[ -n "$file" ]] || continue
    [[ -f "$file" ]] || continue
    rel="${file#"$BASE_DIR"/}"
    hash="$(sha256sum -- "$file" 2>/dev/null | awk '{print $1}')" || return 1
    file_entries+=("$(printf '%s:%s' "$(json_escape "$rel")" "$(json_escape "$hash")")")
  done < <(payload_route_a_paths)
  while IFS= read -r unit_file; do
    [[ -n "$unit_file" ]] || continue
    unit_name="$(basename -- "$unit_file")"
    if [[ -f "$ETC_SYSTEMD_DIR/$unit_name" ]]; then
      hash="$(sha256sum -- "$ETC_SYSTEMD_DIR/$unit_name" 2>/dev/null | awk '{print $1}')" || return 1
      unit_entries+=("$(printf '%s:%s' "$(json_escape "$unit_name")" "$(json_escape "$hash")")")
    fi
  done < <(find "$PAYLOAD_DIR/route-a/systemd" -maxdepth 1 -type f \( -name '*.service' -o -name '*.timer' \) -print | LC_ALL=C sort)

  temp="$(mktemp "${RELEASE_DIR}/.manifest.XXXXXX")" || return 1
  {
    printf '{\n'
    printf '  "schema": "route-a-release/v1",\n'
    printf '  "release_id": %s,\n' "$(json_escape "$RELEASE_TS")"
    printf '  "mode": %s,\n' "$(json_escape "$mode")"
    printf '  "operator": %s,\n' "$(json_escape "$OPERATOR")"
    printf '  "hostname": %s,\n' "$(json_escape "$HOSTNAME_SHORT")"
    printf '  "started_at": %s,\n' "$(json_escape "$STARTED_AT_UTC")"
    printf '  "finished_at": %s,\n' "$(json_escape "$(date -u +%Y-%m-%dT%H:%M:%SZ)")"
    printf '  "payload": %s,\n' "$(json_escape "$PAYLOAD_DIR")"
    printf '  "route_a_base": %s,\n' "$(json_escape "$BASE_DIR")"
    printf '  "engine_key_artifacts": {'
    first=1
    for rel in "${ENGINE_ARTIFACTS[@]}"; do
      (( first )) || printf ', '
      first=0
      printf '%s: %s' "$(json_escape "$rel")" "$(json_escape "${PAYLOAD_ENGINE_HASH[$rel]:-}")"
    done
    printf '},\n'
    printf '  "engine_manifest_sha256": %s,\n' "$(json_escape "${PAYLOAD_ENGINE_MANIFEST_SHA256:-}")"
    printf '  "engine_file_count": %s,\n' "${PAYLOAD_ENGINE_FILE_COUNT:-0}"
    printf '  "route_a_poc_patch": {"status": %s, "path": %s, "sha256": %s},\n' \
      "$(json_escape "$patch_status")" "$(json_escape "${patch_file#"$PAYLOAD_DIR"/}")" "$(json_escape "$patch_sha")"
    printf '  "snapshot_engine_version": {"value": %s, "source": %s, "status": %s},\n' \
      "$(json_escape "$SNAPSHOT_ENGINE_VERSION")" "$(json_escape "$SNAPSHOT_ENGINE_VERSION_SOURCE")" \
      "$(json_escape "$SNAPSHOT_ENGINE_VERSION_STATUS")"
    printf '  "local_settings": {"PROMPT_DISK_GIB": %s, "PROMPT_DISK_TAG": %s, "TF_DS_WINDOW": %s, "TF_DS_STREAMS": %s, "PROMPT_CACHE_GIB": %s, "THINKING_BUDGET": %s},\n' \
      "$(json_escape "${CFG[PROMPT_DISK_GIB]:-}")" "$(json_escape "${CFG[PROMPT_DISK_TAG]:-}")" \
      "$(json_escape "${CFG[POOL]:-}")" "$(json_escape "${CFG[PARALLEL]:-}")" \
      "$(json_escape "${CFG[PROMPT_CACHE_GIB]:-}")" "$(json_escape "${CFG[THINKING_BUDGET]:-}")"
    printf '  "files_sha256": {'
    first=1
    for hash in "${file_entries[@]}"; do
      (( first )) || printf ', '
      first=0
      printf '%s' "$hash"
    done
    printf '},\n'
    printf '  "units_sha256": {'
    first=1
    for hash in "${unit_entries[@]}"; do
      (( first )) || printf ', '
      first=0
      printf '%s' "$hash"
    done
    printf '},\n'
    printf '  "gate": {"source": %s, "ok": %s, "age_seconds": %s, "max_age_hours": %s, "status": %s},\n' \
      "$(json_escape "${GATE_SOURCE:-skipped}")" "$([[ "${GATE_OK:-0}" == 1 ]] && echo true || echo false)" \
      "${GATE_AGE_SECONDS:-0}" "${GATE_MAX_AGE_HOURS:-$DEFAULT_GATE_MAX_AGE_HOURS}" \
      "$([[ "${GATE_OK:-0}" == 1 ]] && echo '"PASS"' || echo '"SKIPPED"')"
    printf '  "preflight": {"status": %s, "pass": %s, "warn": %s, "fail": %s},\n' \
      "$(json_escape "$PREFLIGHT_RESULT")" "$COUNT_PASS" "$COUNT_WARN" "$COUNT_FAIL"
    printf '  "timers_enabled": ['
    first=1
    for hash in "${TIMERS_ENABLED[@]}"; do
      (( first )) || printf ', '
      first=0
      printf '%s' "$(json_escape "$hash")"
    done
    printf '],\n'
    printf '  "rank3_probe": {"status": %s, "host": %s, "unit": "dsv41-route-a-probe.timer"},\n' \
      "$(json_escape "$RANK3_PROBE_STATUS")" "$(json_escape "${CFG[WORKER3]:-}")"
    printf '  "backup_dir": %s,\n' "$(json_escape "$BACKUP_DIR")"
    printf '  "deploy_manifest": %s,\n' "$(json_escape "${DEPLOY_MANIFEST_PATH:-}")"
    printf '  "log_file": %s,\n' "$(json_escape "$LOG_FILE")"
    printf '  "api_key_included": false\n'
    printf '}\n'
  } > "$temp" || { rm -f -- "$temp"; return 1; }
  if ! mv -f -- "$temp" "$json_file"; then
    rm -f -- "$temp"
    return 1
  fi
  MANIFEST_JSON_PATH="$json_file"
  return 0
}

# Enable the seven contract timers on rank0.
enable_rank0_timers() {
  local timer
  local -a failed=()
  local -a enabled=()

  for timer in "${REQUIRED_TIMERS[@]}" "${AUX_TIMERS[@]}"; do
    if [[ ! -f "$ETC_SYSTEMD_DIR/$timer" ]]; then
      failed+=("$timer(missing unit)")
      continue
    fi
    if "$SYSTEMCTL_BIN" enable "$timer" >/dev/null 2>&1 && "$SYSTEMCTL_BIN" restart "$timer" >/dev/null 2>&1; then
      enabled+=("$timer")
    else
      failed+=("$timer")
    fi
  done
  TIMERS_ENABLED=("${enabled[@]}")
  if (( ${#failed[@]} > 0 )); then
    add_fail timers_enable rank0 "failed to enable/start: ${failed[*]}"
    return 1
  fi
  add_pass timers_enable rank0 "enabled and started: ${enabled[*]}"
  return 0
}


# Enable/start the route-a firewall whitelist units (DSV41_API tcp/8888 and
# DSV41_HOST tcp/22,5900,8090,9101). Called after the stack is healthy.
enable_whitelist_units() {
  local unit
  local -a failed=()
  local -a enabled=()

  for unit in "${WHITELIST_UNITS[@]}"; do
    if [[ ! -f "$ETC_SYSTEMD_DIR/$unit" ]]; then
      failed+=("$unit(missing unit)")
      continue
    fi
    if "$SYSTEMCTL_BIN" enable "$unit" >/dev/null 2>&1 && "$SYSTEMCTL_BIN" restart "$unit" >/dev/null 2>&1; then
      enabled+=("$unit")
    else
      failed+=("$unit")
    fi
  done
  if (( ${#failed[@]} > 0 )); then
    add_fail whitelist_enable rank0 "failed to enable/start: ${failed[*]}"
    return 1
  fi
  add_pass whitelist_enable rank0 "enabled and started: ${enabled[*]}"
  return 0
}

# Ensure the boot unit state: route-a enabled, legacy uncensored stack not enabled.
# Never call `systemctl disable` on the linked legacy unit: it would remove the
# /etc unit symlink that rollback.sh and recovery-readiness need. Only move the
# multi-user.target.wants symlink into the release backup (reversible, no unlink).
ensure_boot_activation() {
  local old_unit="dsv41-flash-uncensored.service"
  local old_unit_link="$ETC_SYSTEMD_DIR/$old_unit"
  local old_unit_target="$OLD_DEPLOY_BASE/systemd/$old_unit"
  local wants_link="$ETC_SYSTEMD_DIR/multi-user.target.wants/$old_unit"

  if "$SYSTEMCTL_BIN" enable dsv41-route-a.service >/dev/null 2>&1; then
    add_pass boot_activation rank0 "dsv41-route-a.service enabled for boot"
  else
    add_fail boot_activation rank0 "failed to enable dsv41-route-a.service for boot"
    return 1
  fi
  if [[ ! -e "$old_unit_link" && ! -L "$old_unit_link" && -f "$old_unit_target" ]]; then
    if ln -s -- "$old_unit_target" "$old_unit_link"; then
      add_pass boot_activation rank0 "restored legacy unit symlink (rollback asset): $old_unit_link"
    else
      add_fail boot_activation rank0 "failed to restore legacy unit symlink: $old_unit_link"
      return 1
    fi
  fi
  if [[ -L "$wants_link" || -e "$wants_link" ]]; then
    if [[ -d "$BACKUP_DIR" ]] && mv -- "$wants_link" "$BACKUP_DIR/disabled-$old_unit.wants"; then
      "$SYSTEMCTL_BIN" daemon-reload >/dev/null 2>&1 || true
      add_pass boot_activation rank0 "legacy boot wants link moved to backup: $wants_link"
    else
      add_fail boot_activation rank0 "failed to move legacy boot wants link: $wants_link"
      return 1
    fi
  else
    add_pass boot_activation rank0 "legacy boot wants link absent: $old_unit"
  fi
  return 0
}

# Install external probe script + units on rank3 and enable its timer.
install_rank3_probe() {
  local route_a="$PAYLOAD_DIR/route-a"
  local q_base q_etc q_ts q_probe_sha cmd output probe_sha

  if ! node_target rank3 | grep -q .; then
    add_fail rank3_probe rank3 "WORKER3 is not configured in payload scripts/local.sh"
    RANK3_PROBE_STATUS="failed"
    return 1
  fi
  for file in external-probe.sh dsv41-route-a-probe.service dsv41-route-a-probe.timer; do
    if [[ ! -f "$route_a/scripts/$file" && ! -f "$route_a/systemd/$file" ]]; then
      add_fail rank3_probe rank3 "payload file missing: $file"
      RANK3_PROBE_STATUS="failed"
      return 1
    fi
  done

  probe_sha="$(sha256sum -- "$route_a/scripts/external-probe.sh" | awk '{print $1}')"
  q_base="$(printf '%q' "$BASE_DIR")"
  q_etc="$(printf '%q' "$ETC_SYSTEMD_DIR")"
  q_ts="$(printf '%q' "$RELEASE_TS")"
  q_probe_sha="$probe_sha"

  cmd="$(cat <<EOF
set -euo pipefail
base=$q_base
etc=$q_etc
ts=$q_ts
expected_probe=$q_probe_sha
backup="\$base/state/releases/\$ts/backup/rank3"
mkdir -p "\$backup" "\$base/scripts" "\$base/systemd" "\$etc"
for item in "\$base/scripts/external-probe.sh" "\$etc/dsv41-route-a-probe.service" "\$etc/dsv41-route-a-probe.timer"; do
  if [[ -e "\$item" ]]; then cp -a -- "\$item" "\$backup/\$(basename -- "\$item")"; fi
done
incoming="\$(mktemp -d "\$base/.probe.incoming.XXXXXX")"
cleanup() { [[ -z "\${incoming:-}" ]] || rm -rf -- "\$incoming"; }
trap cleanup EXIT
tar -C "\$incoming" -xf -
put_file() {
  local src="\$1" dst="\$2" mode="\$3" tmp
  tmp="\$(mktemp "\${dst}.tmp.XXXXXX")"
  cp -- "\$src" "\$tmp"
  chmod "\$mode" -- "\$tmp"
  mv -f -- "\$tmp" "\$dst"
}
put_file "\$incoming/external-probe.sh" "\$base/scripts/external-probe.sh" 0755
put_file "\$incoming/dsv41-route-a-probe.service" "\$etc/dsv41-route-a-probe.service" 0644
put_file "\$incoming/dsv41-route-a-probe.timer" "\$etc/dsv41-route-a-probe.timer" 0644
put_file "\$incoming/dsv41-route-a-probe.service" "\$base/systemd/dsv41-route-a-probe.service" 0644
put_file "\$incoming/dsv41-route-a-probe.timer" "\$base/systemd/dsv41-route-a-probe.timer" 0644
actual="\$(sha256sum -- "\$base/scripts/external-probe.sh" | awk '{print \$1}')"
[[ "\$actual" == "\$expected_probe" ]] || { echo "probe script hash mismatch" >&2; exit 1; }
systemctl daemon-reload
systemctl enable dsv41-route-a-probe.timer
systemctl restart dsv41-route-a-probe.timer
incoming=""
echo RANK3_PROBE_OK
EOF
)"
  if ! output="$(tar -cf - -C "$route_a/scripts" external-probe.sh \
      -C "$route_a/systemd" dsv41-route-a-probe.service dsv41-route-a-probe.timer | \
      run_node_cmd rank3 "$cmd" 2>&1)"; then
    add_fail rank3_probe rank3 "install/enable failed: $(sanitize_detail "$output")"
    RANK3_PROBE_STATUS="failed"
    return 1
  fi
  if [[ "$output" != *RANK3_PROBE_OK* ]]; then
    add_fail rank3_probe rank3 "incomplete output: $(sanitize_detail "$output")"
    RANK3_PROBE_STATUS="failed"
    return 1
  fi
  RANK3_PROBE_STATUS="enabled"
  add_pass rank3_probe rank3 "external-probe.sh + dsv41-route-a-probe.{service,timer} installed; timer enabled"
  return 0
}

# Finish with PASS: print result, JSON and exit 0.
finish_pass() {
  FINAL_STATUS="PASS"
  FINISHED_AT_UTC="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  say "RELEASE RESULT PASS (mode=$(release_mode), release=$RELEASE_TS)"
  emit_json "PASS"
  exit "$EXIT_PASS"
}

# Finish with FAIL: record error, print result, JSON and exit 2.
# Args: $1 — reason.
finish_fail() {
  local reason="${1:-release failed}"
  FINAL_STATUS="FAIL"
  FINAL_ERRORS+=("$reason")
  FINISHED_AT_UTC="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  say "RELEASE RESULT FAIL: $reason"
  emit_json "FAIL"
  exit "$EXIT_FAIL"
}

# Engine-only apply: backup, distribute engine, verify, update manifests (no restart).
apply_engine_only() {
  if ! backup_all; then
    finish_fail "engine backup failed; no service was changed"
  fi
  MODIFIED=1
  if ! install_engine_all || ! verify_engine_cluster_matches_payload; then
    say "ROLLBACK: restoring engine backups after engine-only failure"
    local node rollback_ok=1
    restore_rank0_engine || rollback_ok=0
    for node in rank1 rank2 rank3; do
      restore_worker_engine "$node" || rollback_ok=0
    done
    if (( rollback_ok == 1 )); then
      say "ROLLBACK: engine files restored"
    else
      say "ROLLBACK: engine restore incomplete; inspect backups at $BACKUP_DIR"
    fi
    finish_fail "engine-only distribution/verification failed"
  fi
  if ! build_deploy_manifest || ! write_release_manifest_json "engine-only"; then
    rollback_after_failure "engine-only manifest update failed"
    finish_fail "engine-only manifest update failed"
  fi
  add_pass manifest rank0 "manifest written: $MANIFEST_JSON_PATH; deploy manifest: $DEPLOY_MANIFEST_PATH"
  say "engine-only: engine distributed to 4 nodes and verified; service not restarted"
  finish_pass
}

# Full/--no-restart apply flow after preflight PASS.
apply_release() {
  local mode_label
  mode_label="apply"
  (( NO_RESTART == 1 )) && mode_label="no-restart"

  confirm_apply
  init_release_identity
  if ! start_apply_logging; then
    say "RELEASE FAIL: cannot initialize log/lock under $BASE_DIR"
    FINAL_ERRORS+=("cannot initialize log/lock")
    emit_json "FAIL"
    exit "$EXIT_FAIL"
  fi
  say "release: started ts=$RELEASE_TS mode=$mode_label payload=$PAYLOAD_DIR"
  if ! verify_payload_python_compile; then
    finish_fail "python py_compile failed before install (nothing changed)"
  fi

  if ! backup_all; then
    finish_fail "backup failed; service untouched and no files replaced"
  fi
  MODIFIED=1
  if ! prune_non_payload_files; then
    rollback_after_failure "prune of non-payload files failed"
    finish_fail "prune of non-payload files failed"
  fi
  if ! install_route_a_files; then
    rollback_after_failure "route-a file/unit install failed"
    finish_fail "route-a file/unit install failed"
  fi
  if ! verify_installed_route_a; then
    rollback_after_failure "installed route-a file hash verification failed"
    finish_fail "installed route-a file hash verification failed"
  fi

  if (( NO_RESTART == 1 )); then
    if ! install_engine_all || ! verify_engine_cluster_matches_payload; then
      rollback_after_failure "engine install/verification failed during --no-restart"
      finish_fail "engine install/verification failed during --no-restart"
    fi
    if ! build_deploy_manifest || ! write_release_manifest_json "$mode_label"; then
      rollback_after_failure "manifest update failed during --no-restart"
      finish_fail "manifest update failed during --no-restart"
    fi
    add_pass manifest rank0 "manifest written: $MANIFEST_JSON_PATH; deploy manifest: $DEPLOY_MANIFEST_PATH"
    say "release: --no-restart completed; files/units/engine staged; service not restarted; timers/rank3 probe not enabled"
    finish_pass
  fi

  stop_recovery_timer
  if ! stop_route_a_service; then
    rollback_after_failure "could not stop dsv41-route-a.service"
    finish_fail "could not stop dsv41-route-a.service"
  fi
  say "service stopped; distributing engine to rank0 + 3 workers"
  if ! install_engine_all || ! verify_engine_cluster_matches_payload; then
    rollback_after_failure "engine distribution or verification failed"
    finish_fail "engine distribution or verification failed"
  fi
  if ! start_route_a_service; then
    rollback_after_failure "systemctl start failed"
    finish_fail "systemctl start failed"
  fi
  if ! poll_ready "${RELEASE_READY_TIMEOUT:-$DEFAULT_READY_TIMEOUT}" "readiness"; then
    rollback_after_failure "readiness check timed out or failed"
    finish_fail "readiness check timed out or failed"
  fi

  if ! build_deploy_manifest || ! write_release_manifest_json "$mode_label"; then
    rollback_after_failure "manifest generation failed after successful switch"
    finish_fail "manifest generation failed"
  fi
  add_pass manifest rank0 "manifest written: $MANIFEST_JSON_PATH; deploy manifest: $DEPLOY_MANIFEST_PATH"

  local post_ok=1
  ensure_boot_activation || post_ok=0
  enable_rank0_timers || post_ok=0
  enable_whitelist_units || post_ok=0
  install_rank3_probe || post_ok=0
  write_release_manifest_json "$mode_label" || post_ok=0
  if (( post_ok == 1 )); then
    finish_pass
  fi
  finish_fail "service is healthy but timer enable or rank3 probe setup failed; service left running"
}

# Entry point for non-self-test runs.
main() {
  parse_args "$@"
  if (( SELF_TEST == 1 )); then
    run_self_test
    exit $?
  fi
  OPERATOR="${SUDO_USER:-$(id -un 2>/dev/null || echo root)}"
  HOSTNAME_SHORT="$(hostname 2>/dev/null || echo unknown)"
  STARTED_AT_UTC="$(date -u +%Y-%m-%dT%H:%M:%SZ)"

  run_preflight
  if (( COUNT_FAIL > 0 )); then PREFLIGHT_RESULT="FAIL"; else PREFLIGHT_RESULT="PASS"; fi
  say "PREFLIGHT $PREFLIGHT_RESULT (pass=$COUNT_PASS warn=$COUNT_WARN fail=$COUNT_FAIL)"
  if (( DRY_RUN == 1 )); then
    FINISHED_AT_UTC="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    if [[ "$PREFLIGHT_RESULT" == "FAIL" ]]; then
      emit_json "FAIL"
      exit "$EXIT_FAIL"
    fi
    if (( COUNT_WARN > 0 )); then
      emit_json "WARN"
      exit "$EXIT_WARN"
    fi
    emit_json "PASS"
    exit "$EXIT_PASS"
  fi
  if [[ "$PREFLIGHT_RESULT" == "FAIL" ]]; then
    FINISHED_AT_UTC="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    emit_json "FAIL"
    exit "$EXIT_FAIL"
  fi
  if (( EUID != 0 )) && [[ "${RELEASE_FIXTURE_MODE:-0}" != 1 ]]; then
    FINAL_ERRORS+=("--apply must run as root")
    FINAL_STATUS="FAIL"
    emit_json "FAIL"
    exit "$EXIT_FAIL"
  fi
  if (( ENGINE_ONLY == 1 )); then
    confirm_apply
    init_release_identity
    if ! start_apply_logging; then
      say "RELEASE FAIL: cannot initialize log/lock under $BASE_DIR"
      FINAL_ERRORS+=("cannot initialize log/lock")
      emit_json "FAIL"
      exit "$EXIT_FAIL"
    fi
    say "release: started ts=$RELEASE_TS mode=engine-only payload=$PAYLOAD_DIR"
    apply_engine_only
  else
    apply_release
  fi
}

# ---------------------------------------------------------------------------
# Self-test with an isolated fixture (mock ssh/docker/systemctl/curl/stat)
# ---------------------------------------------------------------------------

SELF_TEST_ROOT=""
SELF_TEST_MAIN_PID=""
SELF_TEST_FAILURES=0

cleanup_self_test() {
  # Command substitutions/subshells inherit EXIT traps but keep the parent $$;
  # only the original self-test process (matching BASHPID) may clean up.
  [[ -n "${SELF_TEST_MAIN_PID:-}" && "${BASHPID:-}" == "$SELF_TEST_MAIN_PID" ]] || return 0
  if [[ -n "${SELF_TEST_ROOT:-}" ]]; then
    rm -rf -- "$SELF_TEST_ROOT"
  fi
}

# Record a passing self-test assertion.
# Args: $1 — case name; $2 — message.
st_pass() {
  printf 'SELF-TEST [PASS] %s: %s\n' "${1:?case}" "${2:-ok}"
}

# Record a failing self-test assertion.
# Args: $1 — case name; $2 — message.
st_fail() {
  printf 'SELF-TEST [FAIL] %s: %s\n' "${1:?case}" "${2:-failed}" >&2
  SELF_TEST_FAILURES=$((SELF_TEST_FAILURES + 1))
}

# Assert two strings are equal.
# Args: $1 — case; $2 — actual; $3 — expected; $4 — label.
st_eq() {
  if [[ "$2" == "$3" ]]; then
    st_pass "$1" "${4:-$2}"
  else
    st_fail "$1" "${4:-check}: got '$2', expected '$3'"
  fi
  return 0
}

# Assert output contains a substring.
# Args: $1 — case; $2 — output; $3 — needle.
st_contains() {
  if [[ "$2" == *"$3"* ]]; then
    st_pass "$1" "contains: $3"
  else
    st_fail "$1" "missing substring: $3"
  fi
  return 0
}

# Assert output does not contain a substring.
# Args: $1 — case; $2 — output; $3 — needle.
st_not_contains() {
  if [[ "$2" != *"$3"* ]]; then
    st_pass "$1" "does not contain: $3"
  else
    st_fail "$1" "unexpected substring present: $3"
  fi
  return 0
}

# Assert a file exists.
# Args: $1 — case; $2 — path.
st_file() {
  if [[ -e "$2" ]]; then
    st_pass "$1" "file exists: $2"
  else
    st_fail "$1" "missing file: $2"
  fi
  return 0
}

# Hash a fixture tree's path/type/size/mtime for zero-write assertions.
# Args: $1 — root dir.
fixture_snapshot() {
  local root="$1"
  ( cd -- "$root" && find . -printf '%p|%y|%s|%T@\n' | LC_ALL=C sort | sha256sum | awk '{print $1}' )
}

# Self-test entry point: builds an isolated fixture and exercises dry-run/apply/drift.
run_self_test() {
  detect_python
  if [[ -z "$PYTHON_BIN" ]]; then
    printf 'SELF-TEST FAIL: no working python interpreter for fixtures\n' >&2
    return "$EXIT_FAIL"
  fi
  SELF_TEST_ROOT="$(mktemp -d "${TMPDIR:-/tmp}/route-a-selftest.XXXXXX")" || {
    printf 'SELF-TEST FAIL: cannot create fixture directory\n' >&2
    return "$EXIT_FAIL"
  }
  SELF_TEST_MAIN_PID="$BASHPID"

  local FIX_ROOT="$SELF_TEST_ROOT"
  local NODE0="$FIX_ROOT/node0" NODE1="$FIX_ROOT/node1" NODE2="$FIX_ROOT/node2" NODE3="$FIX_ROOT/node3"
  local PAYLOAD="$FIX_ROOT/payload" MOCK_BIN="$FIX_ROOT/bin"
  local FIXTURE_KEY="fixture-key-0123456789abcdef-not-a-real-secret"
  local node index rel file host1 host2 host3 value target

  mkdir -p "$MOCK_BIN" "$PAYLOAD/route-a/scripts" "$PAYLOAD/route-a/systemd" \
    "$PAYLOAD/route-a/ops" "$PAYLOAD/route-a/tools" "$PAYLOAD/route-a/docs" \
    "$PAYLOAD/engine/native/bin" "$PAYLOAD/engine/bin" "$PAYLOAD/engine/lib" \
    "$PAYLOAD/gate-logs"

  # --- payload fixture: copy real staging scripts/units, add missing contract stubs ---
  for item in "${ROUTE_A_ITEMS[@]}"; do
    if [[ "$item" == "scripts" ]]; then
      while IFS= read -r file; do
        [[ -n "$file" ]] || continue
        rel="${file#"$SCRIPT_DIR/scripts"/}"
        mkdir -p "$PAYLOAD/route-a/scripts/$(dirname -- "$rel")"
        cp -- "$file" "$PAYLOAD/route-a/scripts/$rel"
      done < <(find "$SCRIPT_DIR/scripts" -type f ! -name '*.pyc' -print | LC_ALL=C sort)
    elif [[ -d "$SCRIPT_DIR/$item" ]]; then
      cp -a -- "$SCRIPT_DIR/$item/." "$PAYLOAD/route-a/$item/"
    elif [[ -f "$SCRIPT_DIR/$item" ]]; then
      cp -- "$SCRIPT_DIR/$item" "$PAYLOAD/route-a/$item"
    else
      st_fail fixture "staging item missing: $SCRIPT_DIR/$item"
    fi
  done
  sed -e "s|/root/route-a-1214|$NODE0/root/route-a-1214|g" \
      -e "s|/root/.cache/dsv41-tensorfold|$NODE0/root/.cache/dsv41-tensorfold|g" \
      -e "s|/models/hf|$NODE0/models/hf|g" \
      "$SCRIPT_DIR/scripts/local.sh" > "$PAYLOAD/route-a/scripts/local.sh" || {
        st_fail fixture "cannot rewrite fixture local.sh"
        cleanup_self_test
        return "$EXIT_FAIL"
      }
  for unit in "${REQUIRED_CLUSTER_UNITS[@]}" "${REQUIRED_RANK3_UNITS[@]}"; do
    if [[ ! -f "$PAYLOAD/route-a/systemd/$unit" ]]; then
      if [[ "$unit" == *.timer ]]; then
        printf '[Unit]\nDescription=fixture %s\n\n[Timer]\nOnCalendar=daily\n\n[Install]\nWantedBy=timers.target\n' "$unit" > "$PAYLOAD/route-a/systemd/$unit"
      else
        printf '[Unit]\nDescription=fixture %s\n\n[Service]\nType=oneshot\nExecStart=/bin/true\n' "$unit" > "$PAYLOAD/route-a/systemd/$unit"
      fi
    fi
  done
  if [[ ! -f "$PAYLOAD/route-a/scripts/external-probe.sh" ]]; then
    printf '#!/usr/bin/env bash\n# fixture external probe\nset -euo pipefail\necho probe\n' > "$PAYLOAD/route-a/scripts/external-probe.sh"
  fi
  printf '#!/bin/sh\n# fixture payload native\necho payload-native\n' > "$PAYLOAD/engine/native/bin/tensorfold-native"
  printf '#!/bin/sh\n# fixture payload lanes\necho payload-lanes\n' > "$PAYLOAD/engine/bin/tf-dsv41-lanes"
  printf 'payload-lib\n' > "$PAYLOAD/engine/lib/libtfgrammar.so"
  printf '#!/bin/sh\n# fixture extra tool\necho payload-extra\n' > "$PAYLOAD/engine/bin/extra-tool"
  chmod 0755 "$PAYLOAD/engine/native/bin/tensorfold-native" "$PAYLOAD/engine/bin/tf-dsv41-lanes" \
    "$PAYLOAD/engine/bin/extra-tool" 2>/dev/null || true
  printf '{"ok": true, "timestamp": "%s", "tests": 6, "status": "pass", "suites": {"snapshot_disk": {"passed": 1, "total": 1, "rc": 0}, "snapshot_store": {"passed": 1, "total": 1, "rc": 0}, "prompt_cache": {"passed": 1, "total": 1, "rc": 0}, "lanes_tests": {"passed": 1, "total": 1, "rc": 0}, "native_tests": {"passed": 1, "total": 1, "rc": 0}, "docs_check": {"passed": 1, "total": 1, "rc": 0}, "build_test": {"passed": 1, "total": 2, "failed": 1, "rc": 1, "baseline_failure": "direct_io.test.direct"}}}\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" > "$PAYLOAD/gate-logs/gate-summary.json"
  printf '1/1 probe fixture...OK\nAll 1 tests passed.\nRC=0\nPROBE_RC=0\n' > "$PAYLOAD/gate-logs/realprobe-last.log"
  printf 'diff --git a/fixture b/fixture\n+    const snapshot_engine_version = "route-a-poc-v2";\n' > "$PAYLOAD/route-a-poc.patch"
  {
    printf '=== snapshot_disk ===\nAll 1 tests passed.\nRC=0\n'
    printf '=== snapshot_store ===\nAll 1 tests passed.\nRC=0\n'
    printf '=== prompt_cache ===\nAll 1 tests passed.\nRC=0\n'
    printf '=== docs_check ===\nPASS docs-check fixture\nRC=0\n'
    printf '=== lanes_tests ===\nAll 1 tests passed.\nRC=0\n'
    printf '=== native_tests ===\nAll 1 tests passed.\nRC=0\n'
  } > "$PAYLOAD/gate-logs/test-last.log"
  printf '=== native_build ===\nRC=0\n' > "$PAYLOAD/gate-logs/native-build.log"

  for index in 0 1 2 3; do
    node="$FIX_ROOT/node$index"
    mkdir -p "$node/root/route-a-1214/state" "$node/root/route-a-1214/logs" \
      "$node/root/route-a-1214/engram" \
      "$node/root/route-a-1214/engine/native/bin" "$node/root/route-a-1214/engine/bin" \
      "$node/root/route-a-1214/engine/lib" \
      "$node/root/.cache/dsv41-tensorfold/engram-1214nvfp" \
      "$node/models/hf/tensorfold-dsv41/1214unc1/model" \
      "$node/models/hf/tensorfold-dsv41/kit-6033ea48/kit" \
      "$node/mock" "$node/run/dsv41-flash"
    printf 'old-native-prev\n' > "$node/root/route-a-1214/engine/native/bin/tensorfold-native"
    printf 'old-lanes\n' > "$node/root/route-a-1214/engine/bin/tf-dsv41-lanes"
    printf 'old-lib\n' > "$node/root/route-a-1214/engine/lib/libtfgrammar.so"
    "$PYTHON_BIN" -c 'import sys; open(sys.argv[1], "wb").write(b"E" * int(sys.argv[2]))' \
      "$node/root/route-a-1214/engram/model-00047-of-00048.safetensors" 12345
    "$PYTHON_BIN" -c 'import sys; open(sys.argv[1], "wb").write(b"F" * int(sys.argv[2]))' \
      "$node/root/route-a-1214/engram/model-00048-of-00048.safetensors" 23456
    if [[ "$index" != 0 ]]; then
      cp -- "$node/root/route-a-1214/engram/model-00047-of-00048.safetensors" \
        "$node/root/.cache/dsv41-tensorfold/engram-1214nvfp/model-00047-of-00048.safetensors"
      cp -- "$node/root/route-a-1214/engram/model-00048-of-00048.safetensors" \
        "$node/root/.cache/dsv41-tensorfold/engram-1214nvfp/model-00048-of-00048.safetensors"
    fi
    printf '{"fixture": true}\n' > "$node/models/hf/tensorfold-dsv41/1214unc1/model/config.json"
    printf '{"tokens": 1}\n' > "$node/models/hf/tensorfold-dsv41/1214unc1/dsv41_token_map.json"
    printf 'a\n' > "$node/models/hf/tensorfold-dsv41/kit-6033ea48/kit/data.bin"
    printf '%s  data.bin\n' "$(sha256sum "$node/models/hf/tensorfold-dsv41/kit-6033ea48/kit/data.bin" | awk '{print $1}')" \
      > "$node/models/hf/tensorfold-dsv41/kit-6033ea48/kit/SHA256SUMS"
    printf 'true\n' > "$node/mock/container.running"
    printf 'TF_DS_PROMPT_DISK_GIB=200\nTF_DS_PROMPT_DISK_TAG=route-a-1214unc-842f75fc-20261224\nTF_DS_WINDOW=2097152\nTF_DS_STREAMS=16\n' > "$node/mock/container.env"
    printf '536870912000\n' > "$node/mock/disk_avail_bytes"
    printf '30000\n' > "$node/mock/mem_available_mib"
    printf '0\n' > "$node/mock/swap_used_mib"
    printf '%s\n' "$([[ "$index" == 0 ]] && echo 1 || echo 0)" > "$node/mock/port_listening"
    printf '200\n' > "$node/mock/health_code"
    printf '200\n' > "$node/mock/models_code"
  done

  # rank0 current route-a files/units for backup, plus rollback assets and API key.
  mkdir -p "$NODE0/etc/systemd/system" "$NODE0/root/dsv41-1214/systemd"
  for item in start.sh stop.sh rollback.sh start-switchless.sh README.md scripts systemd ops tools docs; do
    if [[ -d "$PAYLOAD/route-a/$item" ]]; then
      mkdir -p "$NODE0/root/route-a-1214/$item"
      cp -a -- "$PAYLOAD/route-a/$item/." "$NODE0/root/route-a-1214/$item/"
    else
      cp -- "$PAYLOAD/route-a/$item" "$NODE0/root/route-a-1214/$item"
    fi
  done
  cp -- "$PAYLOAD/route-a/systemd/dsv41-route-a.service" "$NODE0/etc/systemd/system/dsv41-route-a.service"
  printf '[Unit]\nDescription=old uncensored\n' > "$NODE0/root/dsv41-1214/systemd/dsv41-flash-uncensored.service"
  mkdir -p "$NODE0/root/dsv41-1214/ops"
  printf '[Unit]\nDescription=old whitelist\n' > "$NODE0/root/dsv41-1214/systemd/dsv41-api-whitelist.service"
  printf '#!/usr/bin/env bash\nexit 0\n' > "$NODE0/root/dsv41-1214/ops/dsv41-api-whitelist.sh"
  chmod +x "$NODE0/root/dsv41-1214/ops/dsv41-api-whitelist.sh"
  cp -- "$NODE0/root/dsv41-1214/systemd/dsv41-flash-uncensored.service" \
    "$NODE0/etc/systemd/system/dsv41-flash-uncensored.service"
  printf '%s\n' "$FIXTURE_KEY" > "$NODE0/run/dsv41-flash/api-key"
  chmod 600 "$NODE0/run/dsv41-flash/api-key" 2>/dev/null || true

  value="$(bash -c 'set +u; source "$1" >/dev/null 2>&1; printf "%s" "${WORKER:-}"' _ "$PAYLOAD/route-a/scripts/local.sh")"
  host1="${value#*@}"
  value="$(bash -c 'set +u; source "$1" >/dev/null 2>&1; printf "%s" "${WORKER2:-}"' _ "$PAYLOAD/route-a/scripts/local.sh")"
  host2="${value#*@}"
  value="$(bash -c 'set +u; source "$1" >/dev/null 2>&1; printf "%s" "${WORKER3:-}"' _ "$PAYLOAD/route-a/scripts/local.sh")"
  host3="${value#*@}"

  # --- mock binaries ---
  cat > "$MOCK_BIN/ssh" <<'MOCK_SSH'
#!/usr/bin/bash
set -uo pipefail
target=""
cmd=""
args=("$@")
for ((i = 0; i < ${#args[@]}; i++)); do
  if [[ "${args[i]}" == *@* ]]; then
    target="${args[i]}"
    cmd="${args[$((i + 1))]:-}"
    break
  fi
done
if [[ -z "$target" || -z "$cmd" ]]; then
  echo "mock ssh: bad arguments" >&2
  exit 255
fi
host="${target#*@}"
if [[ "$host" == "${MOCK_RANK1_HOST:-}" ]]; then rank="node1"
elif [[ "$host" == "${MOCK_RANK2_HOST:-}" ]]; then rank="node2"
elif [[ "$host" == "${MOCK_RANK3_HOST:-}" ]]; then rank="node3"
else
  echo "mock ssh: unknown host $host" >&2
  exit 255
fi
node0="$MOCK_FIXTURE_ROOT/node0"
nodeN="$MOCK_FIXTURE_ROOT/$rank"
cmd="${cmd//$node0/$nodeN}"
export MOCK_NODE="$rank"
export PATH="$MOCK_FIXTURE_ROOT/bin:$PATH"
exec bash -c "$cmd"
MOCK_SSH

  cat > "$MOCK_BIN/docker" <<'MOCK_DOCKER'
#!/usr/bin/bash
set -uo pipefail
node="${MOCK_NODE:-node0}"
mockdir="$MOCK_FIXTURE_ROOT/$node/mock"
if [[ "${1:-}" == "inspect" ]]; then
  shift
  fmt=""
  while (( $# > 0 )); do
    case "$1" in
      -f|--format) fmt="${2:-}"; shift 2 ;;
      *) shift ;;
    esac
  done
  running="$(cat "$mockdir/container.running" 2>/dev/null || echo false)"
  case "$fmt" in
    *State.Running*Config.Env*) printf '%s\n' "$running"; cat "$mockdir/container.env" 2>/dev/null || true ;;
    *Config.Env*) cat "$mockdir/container.env" 2>/dev/null || true ;;
    *State.Running*) printf '%s\n' "$running" ;;
    *) printf '%s\n' "$running" ;;
  esac
  exit 0
fi
if [[ "${1:-}" == "logs" ]]; then
  shift
  # Accept flags such as --since 5m / --tail N and the container name; only fixture logs matter.
  while (( $# > 0 )); do
    case "$1" in
      --since|--tail|-n)
        if (( $# >= 2 )); then shift 2; else shift; fi ;;
      *) shift ;;
    esac
  done
  # Configurable persistent log lines plus an optional one-shot fatal fixture line
  # (consumed on read) so fatal-log rollback tests can recover on the rollback poll.
  if [[ -f "$mockdir/container.log" ]]; then cat "$mockdir/container.log" 2>/dev/null || true; fi
  if [[ -f "$mockdir/container.fatal_once" ]]; then
    cat "$mockdir/container.fatal_once" 2>/dev/null || true
    mv -- "$mockdir/container.fatal_once" "$mockdir/container.fatal_once.consumed" 2>/dev/null || true
  fi
  exit 0
fi
if [[ "${1:-}" == "ps" ]]; then
  running="$(cat "$mockdir/container.running" 2>/dev/null || echo false)"
  [[ "$running" == "true" ]] && printf 'dsv41-route-a-tf mock-image Up\n'
  exit 0
fi
echo "mock docker: unsupported: $*" >&2
exit 1
MOCK_DOCKER

  cat > "$MOCK_BIN/systemctl" <<'MOCK_SYSTEMCTL'
#!/usr/bin/bash
set -uo pipefail
node="${MOCK_NODE:-node0}"
mockdir="$MOCK_FIXTURE_ROOT/$node/mock"
mkdir -p "$mockdir"
printf '%s\n' "$*" >> "$mockdir/systemctl.log"
args=("$@")
action=""
unit=""
for arg in "${args[@]}"; do
  if [[ -z "$action" ]]; then
    [[ "$arg" == -* ]] && continue
    action="$arg"
    continue
  fi
  [[ "$arg" == --* ]] && continue
  if [[ -z "$unit" ]]; then unit="$arg"; fi
done
case "$action" in
  daemon-reload|reload-daemon) exit 0 ;;
  is-active)
    if [[ -f "$mockdir/active_$unit" ]]; then printf 'active\n'; exit 0; else printf 'inactive\n'; exit 3; fi ;;
  is-enabled)
    if [[ -f "$mockdir/enabled_$unit" ]]; then printf 'enabled\n'; exit 0; else printf 'disabled\n'; exit 1; fi ;;
  stop)
    rm -f "$mockdir/active_$unit"
    if [[ "$unit" == "dsv41-route-a.service" ]]; then
      for n in node0 node1 node2 node3; do printf 'false\n' > "$MOCK_FIXTURE_ROOT/$n/mock/container.running"; done
    fi
    exit 0 ;;
  start)
    touch "$mockdir/active_$unit"
    if [[ "$unit" == "dsv41-route-a.service" ]]; then
      for n in node0 node1 node2 node3; do printf 'true\n' > "$MOCK_FIXTURE_ROOT/$n/mock/container.running"; done
    fi
    exit 0 ;;
  enable)
    touch "$mockdir/enabled_$unit"
    if [[ " ${args[*]} " == *" --now "* ]]; then touch "$mockdir/active_$unit"; fi
    exit 0 ;;
  restart)
    touch "$mockdir/active_$unit"
    exit 0 ;;
  disable)
    rm -f "$mockdir/enabled_$unit" "$mockdir/active_$unit"
    exit 0 ;;
  *) exit 0 ;;
esac
MOCK_SYSTEMCTL

  cat > "$MOCK_BIN/curl" <<'MOCK_CURL'
#!/usr/bin/bash
set -uo pipefail
node="${MOCK_NODE:-node0}"
mockdir="$MOCK_FIXTURE_ROOT/$node/mock"
url=""
fmt=""
config_stdin=0
args=("$@")
for ((i = 0; i < ${#args[@]}; i++)); do
  case "${args[i]}" in
    -o) i=$((i + 1)) ;;
    -w) fmt="${args[$((i + 1))]:-}"; i=$((i + 1)) ;;
    --max-time) i=$((i + 1)) ;;
    -K) [[ "${args[$((i + 1))]:-}" == "-" ]] && config_stdin=1; i=$((i + 1)) ;;
    -H) i=$((i + 1)) ;;
    http://*|https://*) url="${args[i]}" ;;
  esac
done
code="404"
if [[ "$url" == */health ]]; then
  code="$(cat "$mockdir/health_code" 2>/dev/null || echo 200)"
elif [[ "$url" == */v1/models ]]; then
  if (( config_stdin )); then
    cfg="$(cat)"
    if [[ "$cfg" == *"Authorization: Bearer "* ]]; then
      key="${cfg#*Authorization: Bearer }"
      key="${key%%\"*}"
      expected="$(cat "$MOCK_FIXTURE_ROOT/node0/run/dsv41-flash/api-key" 2>/dev/null || true)"
      if [[ -n "$key" && "$key" == "$expected" ]]; then
        code="$(cat "$mockdir/models_code" 2>/dev/null || echo 200)"
      else
        code="401"
      fi
    else
      code="401"
    fi
  else
    code="401"
  fi
fi
if [[ "$fmt" == *"%{http_code}"* ]]; then printf '%s' "$code"; fi
exit 0
MOCK_CURL

  cat > "$MOCK_BIN/df" <<'MOCK_DF'
#!/usr/bin/bash
set -uo pipefail
node="${MOCK_NODE:-node0}"
avail="$(cat "$MOCK_FIXTURE_ROOT/$node/mock/disk_avail_bytes" 2>/dev/null || echo 0)"
printf 'Filesystem 1B-blocks Used Available Capacity Mounted on\n'
printf '/dev/mock 1000000000000 100 %s 1%% /\n' "$avail"
MOCK_DF

  cat > "$MOCK_BIN/free" <<'MOCK_FREE'
#!/usr/bin/bash
set -uo pipefail
node="${MOCK_NODE:-node0}"
avail="$(cat "$MOCK_FIXTURE_ROOT/$node/mock/mem_available_mib" 2>/dev/null || echo 0)"
swap="$(cat "$MOCK_FIXTURE_ROOT/$node/mock/swap_used_mib" 2>/dev/null || echo 0)"
printf '              total        used        free      shared  buff/cache   available\n'
printf 'Mem:         124607       90000        5000         300       25000      %s\n' "$avail"
printf 'Swap:         16383       %s       10000\n' "$swap"
MOCK_FREE

  cat > "$MOCK_BIN/ss" <<'MOCK_SS'
#!/usr/bin/bash
set -uo pipefail
node="${MOCK_NODE:-node0}"
listening="$(cat "$MOCK_FIXTURE_ROOT/$node/mock/port_listening" 2>/dev/null || echo 0)"
printf 'State Recv-Q Send-Q Local Address:Port Peer Address:Port\n'
if [[ "$listening" == "1" ]]; then
  printf 'LISTEN 0 4096 0.0.0.0:8888 0.0.0.0:*\n'
fi
MOCK_SS

  cat > "$MOCK_BIN/stat" <<'MOCK_STAT'
#!/usr/bin/bash
set -uo pipefail
args=("$@")
if [[ -n "${MOCK_SYMLINK_PATH:-}" ]]; then
  is_type=0
  target=0
  combined=0
  for arg in "${args[@]}"; do
    if [[ "$arg" == *"%F"* ]]; then
      is_type=1
      [[ "$arg" == *"|"* ]] && combined=1
    fi
    [[ "$arg" == "$MOCK_SYMLINK_PATH" ]] && target=1
  done
  if (( is_type == 1 && target == 1 )); then
    if (( combined )); then printf 'symbolic link|0\n'; else printf 'symbolic link\n'; fi
    exit 0
  fi
fi
if [[ -n "${MOCK_KEY_PATH:-}" ]]; then
  is_mode=0
  target=0
  combined=0
  for arg in "${args[@]}"; do
    if [[ "$arg" == *"%a"* ]]; then
      is_mode=1
      [[ "$arg" == *"|"* ]] && combined=1
    fi
    [[ "$arg" == "$MOCK_KEY_PATH" ]] && target=1
  done
  if (( is_mode == 1 && target == 1 )); then
    if (( combined )); then
      size="$(/usr/bin/stat -c %s -- "$MOCK_KEY_PATH" 2>/dev/null || echo 0)"
      printf 'regular file|600|%s\n' "$size"
    else
      printf '600\n'
    fi
    exit 0
  fi
fi
exec /usr/bin/stat "$@"
MOCK_STAT

  chmod 0755 "$MOCK_BIN"/* 2>/dev/null || true

  # Child release runner with fixture environment; captures stdout+stderr and exit code.
  run_release_child() {
    local out rc
    if out="$(env \
      PATH="$MOCK_BIN:$PATH" \
      MOCK_FIXTURE_ROOT="$FIX_ROOT" \
      MOCK_NODE="node0" \
      MOCK_RANK1_HOST="$host1" \
      MOCK_RANK2_HOST="$host2" \
      MOCK_RANK3_HOST="$host3" \
      MOCK_SYMLINK_PATH="${MOCK_SYMLINK_PATH:-}" \
      MOCK_KEY_PATH="$NODE0/run/dsv41-flash/api-key" \
      RELEASE_FIXTURE_MODE=1 \
      RELEASE_BASE_DIR="$NODE0/root/route-a-1214" \
      RELEASE_ETC_SYSTEMD_DIR="$NODE0/etc/systemd/system" \
      RELEASE_OLD_DEPLOY_BASE="$NODE0/root/dsv41-1214" \
      RELEASE_RUN_KEY_DIR="$NODE0/run/dsv41-flash" \
      RELEASE_RUN_KEY_FILE="$NODE0/run/dsv41-flash/api-key" \
      RELEASE_PAYLOAD_DIR="$PAYLOAD" \
      RELEASE_READY_TIMEOUT="${RELEASE_READY_TIMEOUT:-5}" \
      RELEASE_POLL_SECONDS="${RELEASE_POLL_SECONDS:-0.1}" \
      RELEASE_ROLLBACK_TIMEOUT="${RELEASE_ROLLBACK_TIMEOUT:-5}" \
      bash "$SCRIPT_PATH" "$@" 2>&1)"; then
      rc=0
    else
      rc=$?
    fi
    printf -v "${CHILD_OUT_VAR:?}" '%s' "$out"
    printf -v "${CHILD_RC_VAR:?}" '%s' "$rc"
    if [[ "${RELEASE_SELFTEST_DEBUG:-0}" == "1" ]]; then
      printf -- '--- child rc=%s args=%s ---\n%s\n--- end child ---\n' "$rc" "$*" "$out" >&2
    fi
  }
  CHILD_OUT_VAR="CHILD_OUT"
  CHILD_RC_VAR="CHILD_RC"
  local CHILD_OUT="" CHILD_RC=0

  # --- Case 1: baseline dry-run, PREFLIGHT PASS, zero writes ---
  local before after
  before="$(fixture_snapshot "$FIX_ROOT")"
  run_release_child --dry-run
  after="$(fixture_snapshot "$FIX_ROOT")"
  st_eq "baseline-dry-run" "$CHILD_RC" "0" "exit 0"
  st_contains "baseline-dry-run" "$CHILD_OUT" "PREFLIGHT PASS"
  st_contains "baseline-dry-run" "$CHILD_OUT" '"status":"PASS"'
  st_contains "baseline-dry-run" "$CHILD_OUT" "engram"
  st_contains "baseline-dry-run" "$CHILD_OUT" "disk"
  st_eq "baseline-dry-run" "$before" "$after" "zero writes (tree snapshot unchanged)"
  st_not_contains "baseline-dry-run" "$CHILD_OUT" "$FIXTURE_KEY"

  # --- Case 1b: payload archive/ is a required structure item ---
  mv -- "$PAYLOAD/route-a/archive" "$FIX_ROOT/archive.keep"
  run_release_child --dry-run
  st_eq "archive-required" "$CHILD_RC" "2" "exit 2 when archive/ is missing"
  st_contains "archive-required" "$CHILD_OUT" "PREFLIGHT FAIL"
  st_contains "archive-required" "$CHILD_OUT" "archive/"
  mv -- "$FIX_ROOT/archive.keep" "$PAYLOAD/route-a/archive"

  # --- Case 2: symlink engram (rank1) -> FAIL ---
  target="$NODE1/root/.cache/dsv41-tensorfold/engram-1214nvfp/model-00047-of-00048.safetensors"
  MOCK_SYMLINK_PATH="$target" run_release_child --dry-run
  MOCK_SYMLINK_PATH=""
  st_eq "symlink-engram" "$CHILD_RC" "2" "exit 2"
  st_contains "symlink-engram" "$CHILD_OUT" "PREFLIGHT FAIL"
  st_contains "symlink-engram" "$CHILD_OUT" "symbolic link"

  # --- Case 3: engine hash mismatch (rank2) -> FAIL ---
  target="$NODE2/root/route-a-1214/engine/bin/tf-dsv41-lanes"
  cp -- "$target" "$FIX_ROOT/node2-lanes.orig"
  printf 'mismatch\n' >> "$target"
  run_release_child --dry-run
  cp -- "$FIX_ROOT/node2-lanes.orig" "$target"
  st_eq "engine-hash-mismatch" "$CHILD_RC" "2" "exit 2"
  st_contains "engine-hash-mismatch" "$CHILD_OUT" "PREFLIGHT FAIL"
  st_contains "engine-hash-mismatch" "$CHILD_OUT" "engine_cluster_equal"
  st_contains "engine-hash-mismatch" "$CHILD_OUT" "differs"

  # --- Case 4: quota mismatch (rank1 container env) -> FAIL ---
  target="$NODE1/mock/container.env"
  cp -- "$target" "$FIX_ROOT/node1-env.orig"
  sed -e 's/TF_DS_PROMPT_DISK_GIB=200/TF_DS_PROMPT_DISK_GIB=199/' "$target" > "$FIX_ROOT/node1-env.tmp"
  cp -- "$FIX_ROOT/node1-env.tmp" "$target"
  run_release_child --dry-run
  cp -- "$FIX_ROOT/node1-env.orig" "$target"
  st_eq "quota-mismatch" "$CHILD_RC" "2" "exit 2"
  st_contains "quota-mismatch" "$CHILD_OUT" "PREFLIGHT FAIL"
  st_contains "quota-mismatch" "$CHILD_OUT" "TF_DS_PROMPT_DISK_GIB='199' expected '200'"

  # --- Case 5: disk insufficient (rank2, 220 GiB < 225 GiB) -> FAIL ---
  target="$NODE2/mock/disk_avail_bytes"
  cp -- "$target" "$FIX_ROOT/node2-disk.orig"
  printf '236223201280\n' > "$target"
  run_release_child --dry-run
  cp -- "$FIX_ROOT/node2-disk.orig" "$target"
  st_eq "disk-insufficient" "$CHILD_RC" "2" "exit 2"
  st_contains "disk-insufficient" "$CHILD_OUT" "PREFLIGHT FAIL"
  st_contains "disk-insufficient" "$CHILD_OUT" "root available"
  st_contains "disk-insufficient" "$CHILD_OUT" "< required 225 GiB"

  # --- Case 6: gate-summary ok=false -> FAIL ---
  cp -- "$PAYLOAD/gate-logs/gate-summary.json" "$FIX_ROOT/gate-summary.orig"
  printf '{"ok": false, "tests": 75}\n' > "$PAYLOAD/gate-logs/gate-summary.json"
  run_release_child --dry-run
  cp -- "$FIX_ROOT/gate-summary.orig" "$PAYLOAD/gate-logs/gate-summary.json"
  st_eq "gate-not-ok" "$CHILD_RC" "2" "exit 2"
  st_contains "gate-not-ok" "$CHILD_OUT" "gate-summary.json not ok"

  # --- Case 7: gate-summary absent but valid fallback logs -> PASS ---
  mv -- "$PAYLOAD/gate-logs/gate-summary.json" "$FIX_ROOT/gate-summary.keep"
  {
    printf '=== snapshot_disk ===\nAll 1 tests passed.\nRC=0\n'
    printf '=== snapshot_store ===\nAll 1 tests passed.\nRC=0\n'
    printf '=== prompt_cache ===\nAll 1 tests passed.\nRC=0\n'
    printf '=== docs_check ===\nPASS docs-check fixture\nRC=0\n'
    printf '=== build_test ===\nerror: '\''direct_io.test.direct'\'' failed:\nRC=1\n'
    printf '=== build_test_full ===\nerror: '\''direct_io.test.direct'\'' failed:\nBuild Summary: 1/2 steps succeeded (1 failed); 1/2 tests passed (0 skipped, 1 failed)\nRC=1\n'
    printf '=== lanes_tests ===\nAll 1 tests passed.\nRC=0\n'
    printf '=== native_tests ===\nAll 1 tests passed.\nRC=0\n'
  } > "$PAYLOAD/gate-logs/test-last.log"
  printf 'CMD: zig build native -Doptimize=ReleaseFast\nRC=0\n' > "$PAYLOAD/gate-logs/native-build.log"
  run_release_child --dry-run
  st_eq "gate-log-fallback" "$CHILD_RC" "0" "exit 0"
  st_contains "gate-log-fallback" "$CHILD_OUT" "PREFLIGHT PASS"
  st_contains "gate-log-fallback" "$CHILD_OUT" "gate-summary.json absent; logs satisfy"
  mv -- "$FIX_ROOT/gate-summary.keep" "$PAYLOAD/gate-logs/gate-summary.json"
  # Keep test-last.log/native-build.log from case 7 (counts match the baseline suites) for later summary cases.

  # --- Case 8: full fixture --apply, backup, install, manifest, drift, no key leak ---
  # Persistent normal startup lines include the real `fatal 0` prompt-disk counts line,
  # `non-fatal`/`not fatal` warnings: readiness must NOT treat them as fatal log lines.
  printf 'info: fixture startup normal\ninfo: dsv41 prompt disk counts (startup sync): saves submitted 0 ok 0 failed 0 canceled 0; loads ok 0 failed 0 retried 0 slot timeouts 0 hash mismatches 0; aborts sent 0 acked 0; deletes sent 0 failed 0; forgets sent 0 retried 0 unresolved 0 replayed 0; forget queue overflow 0; forget local overflow 0; pending forgets 0; delete queue overflow 0; delete backlog 0; stale acks 0; expected overflow 0; partial send failures 0; fatal 0\nwarning: dsv41 prompt disk: save acks passed their hard deadline; finalizing the state (backpressure deferred, not fatal)\nwarning: dsv41 prompt disk: retained ack set passed its hard deadline; marking it final (non-fatal)\n' > "$NODE0/mock/container.log"
  printf '# external refusal probe fixture (must not enter manifest)\n' > "$NODE0/root/route-a-1214/tools/refusal_probe_fixture.py"
  run_release_child --apply --yes
  st_eq "fixture-apply" "$CHILD_RC" "0" "exit 0"
  st_contains "fixture-apply" "$CHILD_OUT" "RELEASE RESULT PASS"
  st_contains "fixture-apply" "$CHILD_OUT" '"status":"PASS"'
  st_not_contains "fixture-apply" "$CHILD_OUT" "$FIXTURE_KEY"
  st_not_contains "fixture-apply" "$CHILD_OUT" "recent fatal/panic log lines"
  local release_dir
  release_dir="$(find "$NODE0/root/route-a-1214/state/releases" -mindepth 1 -maxdepth 1 -type d | LC_ALL=C sort | tail -n 1)"
  st_file "fixture-apply" "$release_dir/backup/SHA256SUMS"
  st_file "fixture-apply" "$release_dir/manifest.json"
  st_file "fixture-apply" "$NODE0/root/route-a-1214/state/deploy-manifest.sha256"
  if "$PYTHON_BIN" -c 'import json,sys; d=json.load(open(sys.argv[1], encoding="utf-8")); assert d["schema"]=="route-a-release/v1" and d["mode"]=="apply" and d["api_key_included"] is False and d["gate"]["ok"] is True' \
      "$release_dir/manifest.json" >/dev/null 2>&1; then
    st_pass "fixture-apply" "manifest.json parses and records schema/mode/gate/no-key flag"
  else
    st_fail "fixture-apply" "manifest.json is not valid or missing required fields"
  fi
  if grep -q "scripts/local.sh" "$NODE0/root/route-a-1214/state/deploy-manifest.sha256" 2>/dev/null; then
    st_pass "fixture-apply" "deploy-manifest covers scripts/local.sh"
  else
    st_fail "fixture-apply" "deploy-manifest does not cover scripts/local.sh"
  fi
  if grep -qE '__pycache__|\.pyc$|\.bak\.|refusal_probe' "$NODE0/root/route-a-1214/state/deploy-manifest.sha256" 2>/dev/null; then
    st_fail "fixture-apply" "deploy-manifest contains non-release/external artifacts"
  else
    st_pass "fixture-apply" "deploy-manifest excludes __pycache__/*.pyc, *.bak.* and external refusal probes"
  fi
  st_file "fixture-apply" "$release_dir/backup/pruned/tools/refusal_probe_fixture.py"
  if "$PYTHON_BIN" -c 'import json,sys; d=json.load(open(sys.argv[1], encoding="utf-8")); assert d["snapshot_engine_version"]["value"]=="route-a-poc-v2" and d["snapshot_engine_version"]["status"]=="ok"' \
      "$release_dir/manifest.json" >/dev/null 2>&1; then
    st_pass "fixture-apply" "manifest.json records validated snapshot_engine_version"
  else
    st_fail "fixture-apply" "manifest.json missing snapshot_engine_version"
  fi
  local log_file
  log_file="$(find "$NODE0/root/route-a-1214/logs" -maxdepth 1 -name 'release-*.log' | LC_ALL=C sort | tail -n 1)"
  st_file "fixture-apply" "$log_file"
  if [[ -n "$log_file" ]]; then
    if grep -qF -- "$FIXTURE_KEY" "$log_file" 2>/dev/null; then st_fail "fixture-apply" "log contains API key"; else st_pass "fixture-apply" "log has no API key"; fi
  fi
  if grep -R -qF -- "$FIXTURE_KEY" "$NODE0/root/route-a-1214/state/releases" 2>/dev/null; then
    st_fail "fixture-apply" "state/releases contains API key"
  else
    st_pass "fixture-apply" "state/releases has no API key"
  fi

  local payload_native_hash payload_lanes_hash payload_grammar_hash payload_extra_hash
  payload_native_hash="$(sha256sum -- "$PAYLOAD/engine/native/bin/tensorfold-native" | awk '{print $1}')"
  payload_lanes_hash="$(sha256sum -- "$PAYLOAD/engine/bin/tf-dsv41-lanes" | awk '{print $1}')"
  payload_grammar_hash="$(sha256sum -- "$PAYLOAD/engine/lib/libtfgrammar.so" | awk '{print $1}')"
  payload_extra_hash="$(sha256sum -- "$PAYLOAD/engine/bin/extra-tool" | awk '{print $1}')"
  st_eq "fixture-apply" "$(sha256sum -- "$NODE0/root/route-a-1214/engine/bin/extra-tool" | awk '{print $1}')" "$payload_extra_hash" "node0 engine extra-tool manifest hash"
  for node in "$NODE1" "$NODE2" "$NODE3"; do
    st_eq "fixture-apply" "$(sha256sum -- "$node/root/route-a-1214/engine/native/bin/tensorfold-native" | awk '{print $1}')" "$payload_native_hash" "$(basename "$node") engine native hash"
    st_eq "fixture-apply" "$(sha256sum -- "$node/root/route-a-1214/engine/bin/tf-dsv41-lanes" | awk '{print $1}')" "$payload_lanes_hash" "$(basename "$node") engine lanes hash"
    st_eq "fixture-apply" "$(sha256sum -- "$node/root/route-a-1214/engine/lib/libtfgrammar.so" | awk '{print $1}')" "$payload_grammar_hash" "$(basename "$node") engine grammar hash"
    st_eq "fixture-apply" "$(sha256sum -- "$node/root/route-a-1214/engine/bin/extra-tool" | awk '{print $1}')" "$payload_extra_hash" "$(basename "$node") engine extra-tool manifest hash"
  done
  local timer
  for timer in "${REQUIRED_TIMERS[@]}"; do
    st_file "fixture-apply" "$NODE0/mock/enabled_$timer"
  done
  st_file "fixture-apply" "$NODE0/etc/systemd/system/dsv41-route-a-drift.timer"
  st_file "fixture-apply" "$NODE0/mock/enabled_dsv41-ops-health.timer"
  st_file "fixture-apply" "$NODE0/mock/enabled_dsv41-api-whitelist.service"
  st_file "fixture-apply" "$NODE0/mock/enabled_dsv41-host-whitelist.service"
  st_file "fixture-apply" "$NODE3/root/route-a-1214/scripts/external-probe.sh"
  st_file "fixture-apply" "$NODE3/etc/systemd/system/dsv41-route-a-probe.timer"
  st_file "fixture-apply" "$NODE3/mock/enabled_dsv41-route-a-probe.timer"
  st_eq "fixture-apply" "$(cat "$NODE0/run/dsv41-flash/api-key")" "$FIXTURE_KEY" "live API key unchanged"

  # --- Case 9: drift-check PASS, tamper -> FAIL, restore -> PASS ---
  local drift_out drift_rc
  if drift_out="$(DRIFT_WHITELIST_REQUIRED=0 DRIFT_BASE_DIR="$NODE0/root/route-a-1214" DRIFT_MANIFEST="$NODE0/root/route-a-1214/state/deploy-manifest.sha256" \
      bash "$PAYLOAD/route-a/scripts/drift-check.sh" 2>&1)"; then drift_rc=0; else drift_rc=$?; fi
  st_eq "drift-check" "$drift_rc" "0" "baseline drift exit 0"
  st_contains "drift-check" "$drift_out" "DRIFT PASS"

  printf '\n# tampered\n' >> "$NODE0/root/route-a-1214/scripts/config.sh"
  if drift_out="$(DRIFT_WHITELIST_REQUIRED=0 DRIFT_BASE_DIR="$NODE0/root/route-a-1214" DRIFT_MANIFEST="$NODE0/root/route-a-1214/state/deploy-manifest.sha256" \
      bash "$PAYLOAD/route-a/scripts/drift-check.sh" 2>&1)"; then drift_rc=0; else drift_rc=$?; fi
  st_eq "drift-check" "$drift_rc" "2" "tampered drift exit 2"
  st_contains "drift-check" "$drift_out" "DRIFT FAIL"
  st_contains "drift-check" "$drift_out" "sha256 mismatch"
  cp -- "$PAYLOAD/route-a/scripts/config.sh" "$NODE0/root/route-a-1214/scripts/config.sh"
  if drift_out="$(DRIFT_WHITELIST_REQUIRED=0 DRIFT_BASE_DIR="$NODE0/root/route-a-1214" DRIFT_MANIFEST="$NODE0/root/route-a-1214/state/deploy-manifest.sha256" \
      bash "$PAYLOAD/route-a/scripts/drift-check.sh" 2>&1)"; then drift_rc=0; else drift_rc=$?; fi
  st_eq "drift-check" "$drift_rc" "0" "restored drift exit 0"
  st_contains "drift-check" "$drift_out" "DRIFT PASS"
  printf '#!/bin/sh\n# fixture untracked file\n' > "$NODE0/root/route-a-1214/scripts/untracked-extra.sh"
  if drift_out="$(DRIFT_WHITELIST_REQUIRED=0 DRIFT_BASE_DIR="$NODE0/root/route-a-1214" DRIFT_MANIFEST="$NODE0/root/route-a-1214/state/deploy-manifest.sha256" \
      bash "$PAYLOAD/route-a/scripts/drift-check.sh" 2>&1)"; then drift_rc=0; else drift_rc=$?; fi
  st_eq "drift-check" "$drift_rc" "1" "untracked file drift exit 1"
  st_contains "drift-check" "$drift_out" "DRIFT WARN"
  st_contains "drift-check" "$drift_out" "untracked file"
  rm -f -- "$NODE0/root/route-a-1214/scripts/untracked-extra.sh"

  # --- Case 9b: drift-check whitelist runtime (mock iptables): PASS / flushed -> FAIL ---
  cat > "$MOCK_BIN/drift-iptables" <<'MOCK_DRIFT_IPT'
#!/usr/bin/bash
if [[ "${MOCK_DRIFT_IPT_FLUSHED:-0}" == "1" ]]; then
  case "$*" in
    -C\ INPUT\ *) exit 1 ;;
    -S\ DSV41_API|-S\ DSV41_HOST) exit 0 ;;
  esac
fi
case "$*" in
  -C\ INPUT\ *) exit 0 ;;
  -S\ DSV41_API)
    printf '%s\n' '-A DSV41_API -i lo -j ACCEPT' '-A DSV41_API -s 10.0.0.0/8 -j ACCEPT' \
      '-A DSV41_API -s 192.168.0.0/16 -j ACCEPT' '-A DSV41_API -j DROP'; exit 0 ;;
  -S\ DSV41_HOST)
    printf '%s\n' '-A DSV41_HOST -m conntrack --ctstate ESTABLISHED,RELATED -j ACCEPT' \
      '-A DSV41_HOST -i lo -j ACCEPT' '-A DSV41_HOST -s 10.0.0.0/8 -j ACCEPT' \
      '-A DSV41_HOST -s 192.168.0.0/16 -j ACCEPT' '-A DSV41_HOST -j DROP'; exit 0 ;;
esac
exit 0
MOCK_DRIFT_IPT
  chmod +x "$MOCK_BIN/drift-iptables"
  if drift_out="$(DRIFT_WHITELIST_REQUIRED=1 DRIFT_IPTABLES_BIN="$MOCK_BIN/drift-iptables" \
      DRIFT_BASE_DIR="$NODE0/root/route-a-1214" DRIFT_MANIFEST="$NODE0/root/route-a-1214/state/deploy-manifest.sha256" \
      bash "$PAYLOAD/route-a/scripts/drift-check.sh" 2>&1)"; then drift_rc=0; else drift_rc=$?; fi
  st_eq "drift-check-whitelist" "$drift_rc" "0" "whitelist runtime present -> drift PASS"
  if drift_out="$(MOCK_DRIFT_IPT_FLUSHED=1 DRIFT_WHITELIST_REQUIRED=1 DRIFT_IPTABLES_BIN="$MOCK_BIN/drift-iptables" \
      DRIFT_BASE_DIR="$NODE0/root/route-a-1214" DRIFT_MANIFEST="$NODE0/root/route-a-1214/state/deploy-manifest.sha256" \
      bash "$PAYLOAD/route-a/scripts/drift-check.sh" 2>&1)"; then drift_rc=0; else drift_rc=$?; fi
  st_eq "drift-check-whitelist" "$drift_rc" "2" "flushed whitelist -> drift FAIL"
  st_contains "drift-check-whitelist" "$drift_out" "whitelist chain DSV41_API missing"
  st_contains "drift-check-whitelist" "$drift_out" "whitelist chain DSV41_HOST missing"

  # --- Case 10: --engine-only dry-run passes engine checks without node hash equality ---
  run_release_child --dry-run --engine-only
  st_eq "engine-only-dry-run" "$CHILD_RC" "0" "exit 0"
  st_contains "engine-only-dry-run" "$CHILD_OUT" "PREFLIGHT PASS"

  # --- Case 10b: --engine-only apply rebuilds the FULL manifest (behavior lock) ---
  run_release_child --apply --yes --engine-only
  st_eq "engine-only-apply" "$CHILD_RC" "0" "exit 0"
  st_contains "engine-only-apply" "$CHILD_OUT" "RELEASE RESULT PASS"
  local eng_release_dir
  eng_release_dir="$(find "$NODE0/root/route-a-1214/state/releases" -mindepth 1 -maxdepth 1 -type d | LC_ALL=C sort | tail -n 1)"
  if "$PYTHON_BIN" -c 'import json,sys; d=json.load(open(sys.argv[1], encoding="utf-8")); assert d["mode"]=="engine-only"; files=d["files_sha256"]; assert any(k.endswith("scripts/local.sh") for k in files) and any(k.endswith("README.md") for k in files), sorted(files)[:5]' \
      "$eng_release_dir/manifest.json" >/dev/null 2>&1; then
    st_pass "engine-only-apply" "engine-only rebuilds full manifest (route-a files + engine + units), not engine-only hashes"
  else
    st_fail "engine-only-apply" "engine-only manifest is not a full rebuild"
  fi

  # --- Case 11: gate-summary cross-check parser errors (gate_parse_summary direct) ---
  local gate_case_root="$FIX_ROOT/gate-cases" gate_case_dir gate_now parser_out
  gate_now="$(date +%s)"
  for gate_case_dir in old-ts missing-test-last missing-native-build missing-realprobe count-mismatch; do
    mkdir -p "$gate_case_root/$gate_case_dir"
    cp -a -- "$PAYLOAD/gate-logs/." "$gate_case_root/$gate_case_dir/"
  done
  "$PYTHON_BIN" -c 'import json,sys; p=sys.argv[1]; d=json.load(open(p, encoding="utf-8")); d["timestamp"]="2000-01-01T00:00:00Z"; json.dump(d, open(p, "w", encoding="utf-8"))' \
    "$gate_case_root/old-ts/gate-summary.json"
  parser_out="$(gate_parse_summary "$gate_case_root/old-ts/gate-summary.json" "$gate_case_root/old-ts" "$gate_now" 24 2>&1)"
  st_contains "gate-old-timestamp" "$parser_out" "ERR:summary timestamp stale"
  st_not_contains "gate-old-timestamp" "$parser_out" "OK:"

  mv -- "$gate_case_root/missing-test-last/test-last.log" "$FIX_ROOT/hold-test-last.log"
  parser_out="$(gate_parse_summary "$gate_case_root/missing-test-last/gate-summary.json" "$gate_case_root/missing-test-last" "$gate_now" 24 2>&1)"
  st_contains "gate-missing-test-last" "$parser_out" "ERR:test-last.log missing beside gate-summary.json"

  mv -- "$gate_case_root/missing-native-build/native-build.log" "$FIX_ROOT/hold-native-build.log"
  parser_out="$(gate_parse_summary "$gate_case_root/missing-native-build/gate-summary.json" "$gate_case_root/missing-native-build" "$gate_now" 24 2>&1)"
  st_contains "gate-missing-native-build" "$parser_out" "ERR:native build log missing beside gate-summary.json"

  mv -- "$gate_case_root/missing-realprobe/realprobe-last.log" "$FIX_ROOT/hold-realprobe-last.log"
  parser_out="$(gate_parse_summary "$gate_case_root/missing-realprobe/gate-summary.json" "$gate_case_root/missing-realprobe" "$gate_now" 24 2>&1)"
  st_contains "gate-missing-realprobe" "$parser_out" "ERR:realprobe log missing"

  "$PYTHON_BIN" -c 'import sys; p=sys.argv[1]; t=open(p, encoding="utf-8").read(); t=t.replace("All 1 tests passed.", "All 2 tests passed.", 1); open(p, "w", encoding="utf-8").write(t)' \
    "$gate_case_root/count-mismatch/test-last.log"
  parser_out="$(gate_parse_summary "$gate_case_root/count-mismatch/gate-summary.json" "$gate_case_root/count-mismatch" "$gate_now" 24 2>&1)"
  st_contains "gate-count-mismatch" "$parser_out" "ERR:test-last.log snapshot_disk disagrees with summary suites"

  # Any additional realprobe/native log with RC!=0 must fail even when another matching log is RC=0.
  for gate_case_dir in multi-realprobe multi-native; do
    mkdir -p "$gate_case_root/$gate_case_dir"
    cp -a -- "$PAYLOAD/gate-logs/." "$gate_case_root/$gate_case_dir/"
  done
  printf '1/1 fixture...OK\nAll 1 tests passed.\nRC=1\n' > "$gate_case_root/multi-realprobe/realprobe-old.log"
  parser_out="$(gate_parse_summary "$gate_case_root/multi-realprobe/gate-summary.json" "$gate_case_root/multi-realprobe" "$gate_now" 24 2>&1)"
  st_contains "gate-realprobe-any-fail" "$parser_out" "ERR:realprobe-old.log RC=[1]"
  st_not_contains "gate-realprobe-any-fail" "$parser_out" "OK:"
  printf '=== native_build ===\nRC=1\n' > "$gate_case_root/multi-native/native-build-old.log"
  parser_out="$(gate_parse_summary "$gate_case_root/multi-native/gate-summary.json" "$gate_case_root/multi-native" "$gate_now" 24 2>&1)"
  st_contains "gate-native-any-fail" "$parser_out" "ERR:native-build-old.log RC=[1]"
  st_not_contains "gate-native-any-fail" "$parser_out" "OK:"

  # --- Case 12: kit tamper (non-allowlisted SHA256SUMS mismatch) -> FAIL ---
  local kit_dir kit1 engram47 kit_warn_lines failed_dirs
  kit1="$NODE1/models/hf/tensorfold-dsv41/kit-6033ea48/kit"
  cp -- "$kit1/data.bin" "$FIX_ROOT/kit-data.bin.orig"
  printf '\nkit-tamper\n' >> "$kit1/data.bin"
  run_release_child --dry-run
  cp -- "$FIX_ROOT/kit-data.bin.orig" "$kit1/data.bin"
  st_eq "kit-tamper" "$CHILD_RC" "2" "exit 2"
  st_contains "kit-tamper" "$CHILD_OUT" "PREFLIGHT FAIL"
  st_contains "kit-tamper" "$CHILD_OUT" "rank1 model_assets"
  st_contains "kit-tamper" "$CHILD_OUT" "kit/SHA256SUMS verify=bad"

  # --- Case 13: allowlisted vision/gate_bias_vl mismatch on all nodes -> WARN + RC=1 ---
  cp -- "$NODE0/models/hf/tensorfold-dsv41/kit-6033ea48/kit/SHA256SUMS" "$FIX_ROOT/kit-sha.orig"
  for node in "$NODE0" "$NODE1" "$NODE2" "$NODE3"; do
    kit_dir="$node/models/hf/tensorfold-dsv41/kit-6033ea48/kit"
    mkdir -p "$kit_dir/vision"
    printf 'vision-bias-actual\n' > "$kit_dir/vision/gate_bias_vl.safetensors"
    cp -- "$FIX_ROOT/kit-sha.orig" "$kit_dir/SHA256SUMS"
    printf '%s  vision/gate_bias_vl.safetensors\n' "$(printf '%064d' 0)" >> "$kit_dir/SHA256SUMS"
  done
  run_release_child --dry-run
  for node in "$NODE0" "$NODE1" "$NODE2" "$NODE3"; do
    kit_dir="$node/models/hf/tensorfold-dsv41/kit-6033ea48/kit"
    rm -rf -- "$kit_dir/vision"
    cp -- "$FIX_ROOT/kit-sha.orig" "$kit_dir/SHA256SUMS"
  done
  st_eq "kit-allowlist-warn" "$CHILD_RC" "1" "exit 1"
  st_contains "kit-allowlist-warn" "$CHILD_OUT" "PREFLIGHT PASS"
  st_contains "kit-allowlist-warn" "$CHILD_OUT" '"status":"WARN"'
  st_contains "kit-allowlist-warn" "$CHILD_OUT" '"warn":4,"fail":0'
  st_not_contains "kit-allowlist-warn" "$CHILD_OUT" "PREFLIGHT FAIL"
  kit_warn_lines="$(printf '%s\n' "$CHILD_OUT" | grep -c '^\[WARN\] rank[0-3] model_assets_kit:' || true)"
  st_eq "kit-allowlist-warn" "$kit_warn_lines" "4" "4 node model_assets_kit WARN lines"

  # --- Case 14: Engram same size, different build-key header -> FAIL ---
  engram47="$NODE1/root/.cache/dsv41-tensorfold/engram-1214nvfp/model-00047-of-00048.safetensors"
  cp -- "$engram47" "$FIX_ROOT/engram47.orig"
  "$PYTHON_BIN" -c 'import sys; f=open(sys.argv[1], "r+b"); f.write(b"Z"); f.close()' "$engram47"
  st_eq "engram-header-mismatch" "$(stat -c %s -- "$engram47")" "12345" "fixture size unchanged"
  run_release_child --dry-run
  cp -- "$FIX_ROOT/engram47.orig" "$engram47"
  st_eq "engram-header-mismatch" "$CHILD_RC" "2" "exit 2"
  st_contains "engram-header-mismatch" "$CHILD_OUT" "PREFLIGHT FAIL"
  st_contains "engram-header-mismatch" "$CHILD_OUT" "engram_sizes"
  st_contains "engram-header-mismatch" "$CHILD_OUT" "shard 47 header"
  st_not_contains "engram-header-mismatch" "$CHILD_OUT" "[FAIL] rank1 engram:"

  # --- Case 15: fatal log line during readiness -> apply triggers rollback path ---
  # New payload file + unit must be moved aside to backup/failed-new on rollback.
  printf '#!/bin/sh\necho brand-new-fixture\n' > "$PAYLOAD/route-a/scripts/brand-new-fixture.sh"
  chmod 0755 "$PAYLOAD/route-a/scripts/brand-new-fixture.sh"
  printf '[Unit]\nDescription=fixture new unit\n\n[Service]\nType=oneshot\nExecStart=/bin/true\n' \
    > "$PAYLOAD/route-a/systemd/dsv41-new-fixture.service"
  printf 'info: fixture normal log line\ninfo: dsv41 prompt disk counts (startup sync): fatal 0\nwarning: dsv41 prompt disk: not fatal\n' > "$NODE0/mock/container.log"
  printf 'fatal: fixture synthetic fatal log line\n' > "$NODE0/mock/container.fatal_once"
  run_release_child --apply --yes
  st_eq "fatal-log-rollback" "$CHILD_RC" "2" "exit 2"
  st_contains "fatal-log-rollback" "$CHILD_OUT" "recent fatal/panic log lines on rank0"
  st_contains "fatal-log-rollback" "$CHILD_OUT" "fatal: fixture synthetic fatal log line"
  st_contains "fatal-log-rollback" "$CHILD_OUT" "ROLLBACK: switch failed (readiness check timed out or failed)"
  st_contains "fatal-log-rollback" "$CHILD_OUT" "ROLLBACK: previous route-a deployment restored and healthy"
  st_contains "fatal-log-rollback" "$CHILD_OUT" "RELEASE RESULT FAIL"
  st_contains "fatal-log-rollback" "$CHILD_OUT" '"status":"FAIL"'
  st_not_contains "fatal-log-rollback" "$CHILD_OUT" "did not become healthy"
  st_file "fatal-log-rollback" "$NODE0/mock/container.fatal_once.consumed"
  failed_dirs="$(find "$NODE0/root/route-a-1214" -maxdepth 1 -type d -name 'engine.failed.*' -print -quit)"
  if [[ -n "$failed_dirs" ]]; then
    st_pass "fatal-log-rollback" "rank0 engine.failed snapshot kept by rollback"
  else
    st_fail "fatal-log-rollback" "rollback did not move rank0 engine aside"
  fi
  failed_dirs="$(find "$NODE1/root/route-a-1214" -maxdepth 1 -type d -name 'engine.failed.*' -print -quit)"
  if [[ -n "$failed_dirs" ]]; then
    st_pass "fatal-log-rollback" "rank1 engine.failed snapshot kept by rollback"
  else
    st_fail "fatal-log-rollback" "rollback did not move rank1 engine aside"
  fi
  local failed_new_dir
  failed_new_dir="$(find "$NODE0/root/route-a-1214/state/releases" -mindepth 3 -maxdepth 3 -type d -path '*/backup/failed-new' | LC_ALL=C sort | tail -n 1 || true)"
  if [[ -n "$failed_new_dir" ]]; then
    st_file "fatal-log-rollback" "$failed_new_dir/scripts/brand-new-fixture.sh"
    st_file "fatal-log-rollback" "$failed_new_dir/units/dsv41-new-fixture.service"
    if [[ ! -e "$NODE0/root/route-a-1214/scripts/brand-new-fixture.sh" && ! -e "$NODE0/etc/systemd/system/dsv41-new-fixture.service" ]]; then
      st_pass "fatal-log-rollback" "newly added files/units moved out of BASE and /etc to failed-new"
    else
      st_fail "fatal-log-rollback" "newly added file/unit still present after rollback"
    fi
  else
    st_fail "fatal-log-rollback" "backup/failed-new missing after rollback"
  fi

  # --- Case 16: real engine fatal channel error line (no colon) -> readiness FAIL ---
  printf 'error: dsv41 prompt disk: fatal channel error (DiskChannelFatal); the disk channel is unusable from here\n' > "$NODE0/mock/container.fatal_once"
  run_release_child --apply --yes
  st_eq "fatal-channel-error-rollback" "$CHILD_RC" "2" "exit 2"
  st_contains "fatal-channel-error-rollback" "$CHILD_OUT" "recent fatal/panic log lines on rank0"
  st_contains "fatal-channel-error-rollback" "$CHILD_OUT" "fatal channel error (DiskChannelFatal)"
  st_contains "fatal-channel-error-rollback" "$CHILD_OUT" "ROLLBACK: previous route-a deployment restored and healthy"
  st_contains "fatal-channel-error-rollback" "$CHILD_OUT" "RELEASE RESULT FAIL"
  st_not_contains "fatal-channel-error-rollback" "$CHILD_OUT" "did not become healthy"
  st_file "fatal-channel-error-rollback" "$NODE0/mock/container.fatal_once.consumed"

  # Direct filter checks: normal fatal 0/warnings stay ignored; counts fatal 1 is detected.
  local fatal_filter_ok=1
  if printf '%s\n' 'info: dsv41 prompt disk counts (startup sync): fatal 0' | grep -iE "$FATAL_LOG_GREP_RE" | grep -qiE -v "$FATAL_LOG_EXCLUDE_RE"; then
    fatal_filter_ok=0
  fi
  if printf '%s\n' 'warning: dsv41 prompt disk: backpressure deferred, not fatal' | grep -iE "$FATAL_LOG_GREP_RE" | grep -qiE -v "$FATAL_LOG_EXCLUDE_RE"; then
    fatal_filter_ok=0
  fi
  if ! printf '%s\n' 'info: dsv41 prompt disk counts (startup sync): fatal 1' | grep -iE "$FATAL_LOG_GREP_RE" | grep -qiE -v "$FATAL_LOG_EXCLUDE_RE"; then
    fatal_filter_ok=0
  fi
  st_eq "fatal-filter-regex" "$fatal_filter_ok" "1" "normal fatal 0/warnings ignored, fatal 1 counts detected"

  if (( SELF_TEST_FAILURES > 0 )); then
    printf 'SELF-TEST FAIL: %d assertion(s) failed\n' "$SELF_TEST_FAILURES" >&2
    cleanup_self_test
    return "$EXIT_FAIL"
  fi
  printf 'SELF-TEST PASS: all fixture checks passed (dry-run, symlink, engine hash, quota, disk, gate, gate cross-check, kit tamper/allowlist, engram header, fatal rollback, fatal channel error rollback, apply, drift)\n'
  cleanup_self_test
  return "$EXIT_PASS"
}

main "$@"
