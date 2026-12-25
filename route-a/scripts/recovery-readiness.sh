#!/usr/bin/env bash
# -----------------------------------------------------------------------------
# recovery-readiness.sh — daily read-only recovery readiness gate.
#
# 【无需回滚】Read-only checks; the only file it writes is its own
# state/readiness-status.json (previous copy kept as .bak) plus journal output.
# It never prints or writes API key contents (only stat/size/cmp -s).
#
# Checks:
#   key-live          live /run/dsv41-flash/api-key readable, regular, non-empty
#   key-backup        state/secrets/api-key exists, 0600 root, dir 0700 root,
#                     and `cmp -s` matches the live key (missing/mismatch = FAIL)
#   engram-files      4 ranks: exactly two regular (non-symlink) *.safetensors,
#                     same names/sizes (stat only; never hashes the ~200 GB)
#   engine-sha        4 ranks: 3 key engine artifacts have equal sha256
#   container-env     4 ranks: container TF_DS_PROMPT_DISK_TAG/GIB/WINDOW/STREAMS agree
#   rollback-assets   old unit/drop-in/scripts/old image/weights directory present
#   old-unit-verify   systemd-analyze verify on the old unit passes (if available)
#   ring-ssh          3 ring worker addresses reachable over ssh (parsed from
#                     `systemctl show` Environment or route-a scripts/local.sh;
#                     never the legacy hard-coded management IPs)
#   old-local-addresses  warns when the old local.sh still hardcodes different
#                     (legacy management) addresses
#   manifest          rollback.sh + unit/scripts sha256 match
#                     state/deploy-manifest.sha256; missing manifest is WARN
#                     (FAIL when READINESS_MANIFEST_REQUIRED=1)
#   rollback-dry-run  runs `rollback.sh --dry-run` and checks exit 0
#   rto-baseline      state/rto-baseline.json recorded and fresh (WARN if absent)
#   api-whitelist     tcp/8888 whitelist runtime: DSV41_API chain + INPUT jump +
#                     dsv41-api-whitelist.service active/enabled + release assets
#   host-whitelist    tcp/22,5900,8090,9101 whitelist runtime: DSV41_HOST chain +
#                     INPUT jumps + dsv41-host-whitelist.service active/enabled
#
# Key paths can be overridden with env vars (see the block below) for fixtures.
# Exit codes: 0 PASS, 1 WARN, 2 FAIL.
# -----------------------------------------------------------------------------
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "$(readlink -f "${BASH_SOURCE[0]}")")" && pwd -P)"
BASE="${READINESS_ROOT:-$(cd -- "$SCRIPT_DIR/.." && pwd -P)}"
STATE_DIR="${READINESS_STATE_DIR:-$BASE/state}"
STATUS_FILE="${READINESS_STATUS_FILE:-$STATE_DIR/readiness-status.json}"
LOCK_FILE="${READINESS_LOCK_FILE:-$STATE_DIR/readiness.lock}"
LIVE_KEY_FILE="${READINESS_KEY_LIVE:-/run/dsv41-flash/api-key}"
KEY_BACKUP_FILE="${READINESS_KEY_BACKUP:-$STATE_DIR/secrets/api-key}"
KEY_SECRETS_DIR="${READINESS_KEY_SECRETS_DIR:-$STATE_DIR/secrets}"
MANIFEST_FILE="${READINESS_MANIFEST:-$STATE_DIR/deploy-manifest.sha256}"
MANIFEST_REQUIRED="${READINESS_MANIFEST_REQUIRED:-0}"
OLD_ROOT="${READINESS_OLD_ROOT:-/root/dsv41-1214}"
OLD_UNIT="${READINESS_OLD_UNIT:-/etc/systemd/system/dsv41-flash-uncensored.service}"
OLD_IMAGE="${READINESS_OLD_IMAGE:-tensorfold-dsv41:native-26ca509cac1c}"
OLD_WEIGHTS="${READINESS_OLD_WEIGHTS:-/models/DeepSeek-V4.1-Flash-1214-Uncensored-NVFP4-v1}"
OLD_LOCAL_SH="${READINESS_OLD_LOCAL_SH:-$OLD_ROOT/uncensored/scripts/local.sh}"
OLD_START_SH="${READINESS_OLD_START_SH:-$OLD_ROOT/uncensored/start-switchless.sh}"
OLD_STOP_SH="${READINESS_OLD_STOP_SH:-$OLD_ROOT/uncensored/stop.sh}"
RANK0_ENGRAM_DIR="${READINESS_RANK0_ENGRAM_DIR:-$BASE/engram}"
WORKER_ENGRAM_DIR="${READINESS_WORKER_ENGRAM_DIR:-/root/.cache/dsv41-tensorfold/engram-1214nvfp}"
ENGINE_DIR="${READINESS_ENGINE_DIR:-$BASE/engine}"
EXPECT_UID="${READINESS_EXPECT_UID:-0}"
EXPECT_GID="${READINESS_EXPECT_GID:-0}"
EXPECT_KEY_FILE_MODE="${READINESS_EXPECT_KEY_FILE_MODE:-600}"
EXPECT_KEY_DIR_MODE="${READINESS_EXPECT_KEY_DIR_MODE:-700}"
RTO_BASELINE_FILE="${READINESS_RTO_BASELINE:-$STATE_DIR/rto-baseline.json}"
RTO_MAX_AGE_DAYS="${READINESS_RTO_MAX_AGE_DAYS:-90}"
ROLLBACK_DRY_RUN="${READINESS_ROLLBACK_DRY_RUN:-1}"
API_WHITELIST_REQUIRED="${READINESS_API_WHITELIST_REQUIRED:-1}"
HOST_WHITELIST_REQUIRED="${READINESS_HOST_WHITELIST_REQUIRED:-1}"
IPTABLES_BIN="${READINESS_IPTABLES_BIN:-iptables}"
IP6TABLES_BIN="${READINESS_IP6TABLES_BIN:-ip6tables}"
HOST_WHITELIST_PORTS=(22 5900 8090 9101)
CONTAINER_NAME="${READINESS_CONTAINER_NAME:-dsv41-route-a-tf}"
OLD_SERVICE="dsv41-flash-uncensored.service"
SSH_RETRIES="${READINESS_SSH_RETRIES:-2}"
SSH_TIMEOUT="${READINESS_SSH_TIMEOUT:-5}"
SSH_RETRY_DELAY="${READINESS_SSH_RETRY_DELAY:-1}"
ENGINE_ARTIFACTS=("native/bin/tensorfold-native" "bin/tf-dsv41-lanes" "lib/libtfgrammar.so")
EXPECTED_ENGRAM_NAMES=("model-00047-of-00048.safetensors" "model-00048-of-00048.safetensors")

STARTED_AT="$(date -Is)"
START_EPOCH="$(date +%s)"
PASS_COUNT=0
WARN_COUNT=0
FAIL_COUNT=0
CHECKS_TSV=""
LOCK_KIND=""
STATUS_TMP=""

# Cleanup trap: remove only our own temp files and release the lock.
cleanup_on_exit() {
  local rc=$?

  [[ -z "$CHECKS_TSV" ]] || rm -f "$CHECKS_TSV" 2>/dev/null || true
  [[ -z "$STATUS_TMP" ]] || rm -f "$STATUS_TMP" 2>/dev/null || true
  case "$LOCK_KIND" in
    flock) exec 9>&- ;;
    mkdir) rmdir "$LOCK_FILE.d" 2>/dev/null || true ;;
  esac
  return "$rc"
}

# Take state/readiness.lock non-blocking. Returns 1 when busy.
acquire_lock() {
  mkdir -p "$STATE_DIR" 2>/dev/null || return 1
  if command -v flock >/dev/null 2>&1; then
    exec 9>>"$LOCK_FILE"
    if ! flock -n 9; then
      exec 9>&-
      return 1
    fi
    LOCK_KIND="flock"
  else
    # Portable fallback for hosts without flock(1) (e.g. Git Bash test hosts).
    if ! mkdir "$LOCK_FILE.d" 2>/dev/null; then
      return 1
    fi
    LOCK_KIND="mkdir"
  fi
  CHECKS_TSV="$(mktemp "$STATE_DIR/.readiness-checks.XXXXXX")" || {
    case "$LOCK_KIND" in
      flock) exec 9>&- ;;
      mkdir) rmdir "$LOCK_FILE.d" 2>/dev/null || true ;;
    esac
    LOCK_KIND=""
    return 1
  }
  return 0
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

# Record one check result: prints it, counts it, and appends to the TSV for the JSON.
# Args: $1 — check id; $2 — PASS|WARN|FAIL; $3 — detail.
record() {
  local id="${1:?check id required}"
  local status="${2:?status required}"
  local detail

  detail="$(one_line "${3:-}")"
  case "$status" in
    PASS) PASS_COUNT=$((PASS_COUNT + 1)) ;;
    WARN) WARN_COUNT=$((WARN_COUNT + 1)) ;;
    FAIL) FAIL_COUNT=$((FAIL_COUNT + 1)) ;;
    *) status="FAIL"; FAIL_COUNT=$((FAIL_COUNT + 1)); detail="invalid status from check" ;;
  esac
  printf '%s %s: %s\n' "$status" "$id" "$detail"
  printf '%s\t%s\t%s\n' "$id" "$status" "$detail" >>"$CHECKS_TSV"
}

# True when a command exists.
have() {
  command -v "$1" >/dev/null 2>&1
}

# Run ssh with batch mode and a connect timeout.
# Args: $1 — user@host; $2.. — remote command.
ssh_target() {
  local host="${1:?host required}"

  shift
  ssh -o BatchMode=yes -o ConnectTimeout="$SSH_TIMEOUT" -o ServerAliveInterval=5 -o ServerAliveCountMax=1 \
    "$host" "$@" 2>/dev/null
}

# Parse KEY=value assignments from a local.sh file (quotes and comments stripped).
# Args: $1 — file; $2 — variable name; prints value or empty.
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

# Resolve the three ring worker SSH targets.
# Priority: systemd Environment of the old unit, then route-a scripts/local.sh.
# Sets WORKER_HOSTS (array) and WORKER_SOURCE ("systemd" | "local.sh" | "none").
resolve_ring_workers() {
  local environment_line="" key value source="none"
  local -A found=()
  local index

  WORKER_HOSTS=()
  if have systemctl; then
    environment_line="$(systemctl show "$OLD_SERVICE" -p Environment --value 2>/dev/null || true)"
  fi
  if [[ -n "$environment_line" ]]; then
    for token in $environment_line; do
      case "$token" in
        WORKER=*) value="${token#WORKER=}"; found[1]="$value" ;;
        WORKER2=*) value="${token#WORKER2=}"; found[2]="$value" ;;
        WORKER3=*) value="${token#WORKER3=}"; found[3]="$value" ;;
      esac
    done
    if [[ -n "${found[1]:-}" || -n "${found[2]:-}" || -n "${found[3]:-}" ]]; then
      source="systemd"
    fi
  fi
  if [[ "$source" == "none" ]]; then
    for index in 1 2 3; do
      key="WORKER"
      (( index == 1 )) || key="WORKER${index}"
      value="$(parse_shell_assignment "$BASE/scripts/local.sh" "$key")"
      [[ -z "$value" ]] || found[$index]="$value"
    done
    if [[ -n "${found[1]:-}" || -n "${found[2]:-}" || -n "${found[3]:-}" ]]; then
      source="local.sh"
    fi
  fi
  # Explicit environment overrides (useful for tests and unusual layouts).
  for index in 1 2 3; do
    value="${READINESS_WORKER_OVERRIDE:-}"
    if [[ -n "$value" && "$index" == 1 ]]; then
      found[1]="$value"
      source="override"
    fi
  done
  if [[ -n "${READINESS_WORKER1:-}" ]]; then found[1]="$READINESS_WORKER1"; source="override"; fi
  if [[ -n "${READINESS_WORKER2:-}" ]]; then found[2]="$READINESS_WORKER2"; source="override"; fi
  if [[ -n "${READINESS_WORKER3:-}" ]]; then found[3]="$READINESS_WORKER3"; source="override"; fi
  for index in 1 2 3; do
    [[ -z "${found[$index]:-}" ]] || WORKER_HOSTS+=("${found[$index]}")
  done
  WORKER_SOURCE="$source"
}

# Strip an optional user@ from an SSH target.
host_only() {
  local target="${1-}"

  printf '%s\n' "${target#*@}"
}

# --- key chain ---------------------------------------------------------------

# a) live key readable, regular, non-empty (warn on non-standard permissions).
check_key_live() {
  local mode uid gid size

  if [[ ! -e "$LIVE_KEY_FILE" ]]; then
    record key-live FAIL "live key file missing: $LIVE_KEY_FILE"
    return 0
  fi
  if [[ ! -f "$LIVE_KEY_FILE" || -L "$LIVE_KEY_FILE" ]]; then
    record key-live FAIL "live key is not a regular file: $LIVE_KEY_FILE"
    return 0
  fi
  if [[ ! -r "$LIVE_KEY_FILE" ]]; then
    record key-live FAIL "live key is not readable: $LIVE_KEY_FILE"
    return 0
  fi
  size="$(stat -c '%s' "$LIVE_KEY_FILE" 2>/dev/null || echo 0)"
  if [[ ! "$size" =~ ^[0-9]+$ ]] || (( size == 0 )); then
    record key-live FAIL "live key is empty: $LIVE_KEY_FILE"
    return 0
  fi
  mode="$(stat -c '%a' "$LIVE_KEY_FILE" 2>/dev/null || echo '?')"
  uid="$(stat -c '%u' "$LIVE_KEY_FILE" 2>/dev/null || echo '?')"
  gid="$(stat -c '%g' "$LIVE_KEY_FILE" 2>/dev/null || echo '?')"
  if [[ "$mode" != "$EXPECT_KEY_FILE_MODE" || "$uid" != "$EXPECT_UID" || "$gid" != "$EXPECT_GID" ]]; then
    record key-live WARN "live key readable ($size bytes) but mode=$mode uid=$uid gid=$gid (expected mode=$EXPECT_KEY_FILE_MODE uid=$EXPECT_UID gid=$EXPECT_GID)"
    return 0
  fi
  record key-live PASS "live key readable, regular, non-empty ($size bytes, mode=$mode uid=$uid gid=$gid)"
}

# b) persistent backup exists with strict permissions and matches the live key.
check_key_backup() {
  local problems=()
  local dir_mode dir_uid dir_gid file_mode file_uid file_gid file_size
  local dir_checked=0

  if [[ ! -d "$KEY_SECRETS_DIR" ]]; then
    problems+=("secrets directory missing: $KEY_SECRETS_DIR")
  else
    dir_checked=1
    dir_mode="$(stat -c '%a' "$KEY_SECRETS_DIR" 2>/dev/null || echo '?')"
    dir_uid="$(stat -c '%u' "$KEY_SECRETS_DIR" 2>/dev/null || echo '?')"
    dir_gid="$(stat -c '%g' "$KEY_SECRETS_DIR" 2>/dev/null || echo '?')"
    if [[ "$dir_mode" != "$EXPECT_KEY_DIR_MODE" ]]; then
      problems+=("secrets dir mode=$dir_mode (expected $EXPECT_KEY_DIR_MODE)")
    fi
    if [[ "$dir_uid" != "$EXPECT_UID" || "$dir_gid" != "$EXPECT_GID" ]]; then
      problems+=("secrets dir owner uid=$dir_uid gid=$dir_gid (expected $EXPECT_UID:$EXPECT_GID)")
    fi
  fi
  if [[ ! -f "$KEY_BACKUP_FILE" || -L "$KEY_BACKUP_FILE" ]]; then
    problems+=("persistent key backup missing or not regular: $KEY_BACKUP_FILE")
  else
    file_mode="$(stat -c '%a' "$KEY_BACKUP_FILE" 2>/dev/null || echo '?')"
    file_uid="$(stat -c '%u' "$KEY_BACKUP_FILE" 2>/dev/null || echo '?')"
    file_gid="$(stat -c '%g' "$KEY_BACKUP_FILE" 2>/dev/null || echo '?')"
    file_size="$(stat -c '%s' "$KEY_BACKUP_FILE" 2>/dev/null || echo 0)"
    if [[ "$file_mode" != "$EXPECT_KEY_FILE_MODE" ]]; then
      problems+=("backup mode=$file_mode (expected $EXPECT_KEY_FILE_MODE)")
    fi
    if [[ "$file_uid" != "$EXPECT_UID" || "$file_gid" != "$EXPECT_GID" ]]; then
      problems+=("backup owner uid=$file_uid gid=$file_gid (expected $EXPECT_UID:$EXPECT_GID)")
    fi
    if [[ ! "$file_size" =~ ^[0-9]+$ ]] || (( file_size == 0 )); then
      problems+=("backup is empty")
    fi
    if [[ -r "$LIVE_KEY_FILE" && -r "$KEY_BACKUP_FILE" ]]; then
      if ! cmp -s "$KEY_BACKUP_FILE" "$LIVE_KEY_FILE"; then
        problems+=("backup differs from live key (cmp -s mismatch)")
      fi
    else
      problems+=("cannot compare with live key (unreadable)")
    fi
  fi
  if (( ${#problems[@]} > 0 )); then
    record key-backup FAIL "$(IFS='; '; echo "${problems[*]}")"
    return 0
  fi
  record key-backup PASS "backup matches live key (mode=$EXPECT_KEY_FILE_MODE owner=$EXPECT_UID:$EXPECT_GID, dir mode=$EXPECT_KEY_DIR_MODE, dir_checked=$dir_checked)"
}

# --- cold start / four-rank consistency -------------------------------------

# List *.safetensors in a local directory as sorted "name|kind|size" lines.
# Args: $1 — directory.
list_engram_local() {
  local dir="${1:?dir required}"
  local f name kind size lines=""

  if [[ ! -d "$dir" ]]; then
    printf 'MISSING_DIR %s\n' "$dir"
    return 0
  fi
  for f in "$dir"/*.safetensors; do
    [[ -e "$f" || -L "$f" ]] || continue
    name="${f##*/}"
    if [[ -L "$f" ]]; then
      kind="symlink"
    elif [[ -f "$f" ]]; then
      kind="regular"
    else
      kind="other"
    fi
    size="$(stat -c '%s' "$f" 2>/dev/null || echo 0)"
    lines+="${name}|${kind}|${size}"$'\n'
  done
  if [[ -z "$lines" ]]; then
    printf 'NO_FILES %s\n' "$dir"
    return 0
  fi
  printf '%s' "$lines" | LC_ALL=C sort
}

# Validate one "name|kind|size" listing: exactly the two expected regular files.
# Args: $1 — listing; $2 — label; prints problem text or empty.
validate_engram_listing() {
  local listing="${1-}"
  local label="${2:-node}"
  local line count=0 name kind size
  local -a problems=()

  case "$listing" in
    MISSING_DIR*|NO_FILES*|SSH_FAILED*)
      printf '%s\n' "$label: ${listing%% *}"
      return 0
      ;;
  esac
  while IFS='|' read -r name kind size; do
    [[ -n "$name" ]] || continue
    count=$((count + 1))
    if [[ "$kind" != "regular" ]]; then
      problems+=("$name is $kind (symlink/other; must be regular file)")
    fi
    if [[ ! "$size" =~ ^[1-9][0-9]*$ ]]; then
      problems+=("$name has invalid size '$size'")
    fi
  done <<<"$listing"
  if (( count != 2 )); then
    problems+=("found $count *.safetensors (expected 2)")
  fi
  for name in "${EXPECTED_ENGRAM_NAMES[@]}"; do
    if ! grep -q "^${name}|" <<<"$listing"; then
      problems+=("missing $name")
    fi
  done
  if (( ${#problems[@]} > 0 )); then
    printf '%s: %s\n' "$label" "$(IFS='; '; echo "${problems[*]}")"
  fi
}

# Remote listing command for the worker engram directory.
worker_engram_cmd() {
  printf '%s' "for f in '$WORKER_ENGRAM_DIR'/*.safetensors; do [ -e \"\$f\" ] || [ -L \"\$f\" ] || continue; n=\${f##*/}; if [ -L \"\$f\" ]; then k=symlink; elif [ -f \"\$f\" ]; then k=regular; else k=other; fi; s=\$(stat -c %s \"\$f\" 2>/dev/null || echo 0); printf '%s|%s|%s\n' \"\$n\" \"\$k\" \"\$s\"; done | LC_ALL=C sort"
}

# Check the 4 ranks' engram directories: regular files, same names and sizes.
check_engram_files() {
  local label local_listing worker_listing problem
  local -a problems=()
  local index=0
  local host

  local_listing="$(list_engram_local "$RANK0_ENGRAM_DIR")"
  problem="$(validate_engram_listing "$local_listing" "rank0")"
  [[ -z "$problem" ]] || problems+=("$problem")
  for host in "${WORKER_HOSTS[@]}"; do
    index=$((index + 1))
    if [[ "$local_listing" == MISSING_DIR* || "$local_listing" == NO_FILES* || -z "$local_listing" ]]; then
      worker_listing="$(ssh_target "$host" "$(worker_engram_cmd)" 2>/dev/null || echo SSH_FAILED)"
    else
      worker_listing="$(ssh_target "$host" "$(worker_engram_cmd)" 2>/dev/null || echo SSH_FAILED)"
    fi
    problem="$(validate_engram_listing "$worker_listing" "rank$index($(host_only "$host"))")"
    [[ -z "$problem" ]] || problems+=("$problem")
    if [[ "$worker_listing" != "$local_listing" ]]; then
      problems+=("rank$index listing differs from rank0")
    fi
  done
  if (( ${#WORKER_HOSTS[@]} != 3 )); then
    problems+=("resolved ${#WORKER_HOSTS[@]} worker hosts (expected 3; source=$WORKER_SOURCE)")
  fi
  if (( ${#problems[@]} > 0 )); then
    record engram-files FAIL "$(IFS='; '; echo "${problems[*]}")"
    return 0
  fi
  local names_and_sizes
  names_and_sizes="$(printf '%s\n' "$local_listing" | awk -F'|' '{printf "%s%s:%s", sep, $1, $3; sep=", "}')"
  record engram-files PASS "4 ranks agree: 2 regular safetensors each ($names_and_sizes)"
}

# Hash the 3 key engine artifacts locally as sorted "relpath hash" lines.
local_engine_hashes() {
  local rel path hash lines=""

  for rel in "${ENGINE_ARTIFACTS[@]}"; do
    path="$ENGINE_DIR/$rel"
    if [[ ! -f "$path" || ! -r "$path" ]]; then
      printf 'MISSING %s\n' "$rel"
      return 0
    fi
    hash="$(sha256sum "$path" 2>/dev/null | awk '{print $1}')"
    if [[ ! "$hash" =~ ^[0-9a-fA-F]{64}$ ]]; then
      printf 'HASH_FAILED %s\n' "$rel"
      return 0
    fi
    lines+="${rel} ${hash}"$'\n'
  done
  printf '%s' "$lines" | LC_ALL=C sort
}

# Remote command hashing the 3 key engine artifacts.
worker_engine_hash_cmd() {
  printf '%s' "cd '$ENGINE_DIR' 2>/dev/null || { echo MISSING_DIR; exit 0; }; sha256sum ${ENGINE_ARTIFACTS[*]} 2>/dev/null | awk '{h=\$1; \$1=\"\"; sub(/^[[:space:]]+/, \"\"); print \$0\" \"h}' | LC_ALL=C sort"
}

# Check the 4 ranks' engine artifacts sha256 are equal.
check_engine_sha() {
  local local_hashes remote_hashes first_line
  local -a problems=()
  local index=0 host

  local_hashes="$(local_engine_hashes)"
  case "$local_hashes" in
    MISSING*|HASH_FAILED*)
      record engine-sha FAIL "rank0 engine artifact problem: ${local_hashes//$'\n'/; }"
      return 0
      ;;
  esac
  for host in "${WORKER_HOSTS[@]}"; do
    index=$((index + 1))
    remote_hashes="$(ssh_target "$host" "$(worker_engine_hash_cmd)" 2>/dev/null || echo SSH_FAILED)"
    case "$remote_hashes" in
      SSH_FAILED*|MISSING_DIR*|MISSING*|HASH_FAILED*)
        problems+=("rank$index($(host_only "$host")): $(printf '%s' "$remote_hashes" | head -n1)")
        continue
        ;;
    esac
    if [[ "$remote_hashes" != "$local_hashes" ]]; then
      problems+=("rank$index($(host_only "$host")) engine sha256 differs from rank0")
    fi
  done
  if (( ${#WORKER_HOSTS[@]} != 3 )); then
    problems+=("resolved ${#WORKER_HOSTS[@]} worker hosts (expected 3; source=$WORKER_SOURCE)")
  fi
  if (( ${#problems[@]} > 0 )); then
    record engine-sha FAIL "$(IFS='; '; echo "${problems[*]}")"
    return 0
  fi
  first_line="${local_hashes%%$'\n'*}"
  local short_hash="${first_line##* }"
  short_hash="${short_hash:0:12}"
  record engine-sha PASS "4 ranks match on ${#ENGINE_ARTIFACTS[@]} artifacts (e.g. ${first_line%% *}=${short_hash}...)"
}

# Filter the four required TF_DS_* container env vars from `docker inspect` output.
filter_container_env() {
  printf '%s\n' "$1" | grep -E '^(TF_DS_PROMPT_DISK_TAG|TF_DS_PROMPT_DISK_GIB|TF_DS_WINDOW|TF_DS_STREAMS)=' | LC_ALL=C sort || true
}

# Check the 4 ranks' container env TAG/GIB/WINDOW/STREAMS agree.
check_container_env() {
  local local_env remote_raw remote_env
  local -a problems=()
  local index=0 host

  if ! local_env="$(docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' "$CONTAINER_NAME" 2>/dev/null)"; then
    if [[ "${READINESS_ALLOW_NO_CONTAINER:-0}" == "1" ]]; then
      record container-env WARN "rank0 container $CONTAINER_NAME not inspectable (pre-start advisory; container-env skipped)"
      return 0
    fi
    record container-env FAIL "rank0 container $CONTAINER_NAME not inspectable (missing?)"
    return 0
  fi
  local_env="$(filter_container_env "$local_env")"
  if [[ "$(grep -c . <<<"$local_env" || true)" != "4" ]]; then
    record container-env FAIL "rank0 container env missing required TF_DS_PROMPT_DISK_TAG/GIB/WINDOW/STREAMS entries"
    return 0
  fi
  for host in "${WORKER_HOSTS[@]}"; do
    index=$((index + 1))
    if ! remote_raw="$(ssh_target "$host" "docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' '$CONTAINER_NAME'" 2>/dev/null)"; then
      problems+=("rank$index($(host_only "$host")): container inspect failed")
      continue
    fi
    remote_env="$(filter_container_env "$remote_raw")"
    if [[ "$remote_env" != "$local_env" ]]; then
      problems+=("rank$index($(host_only "$host")) container env differs from rank0")
    fi
  done
  if (( ${#WORKER_HOSTS[@]} != 3 )); then
    problems+=("resolved ${#WORKER_HOSTS[@]} worker hosts (expected 3; source=$WORKER_SOURCE)")
  fi
  if (( ${#problems[@]} > 0 )); then
    record container-env FAIL "$(IFS='; '; echo "${problems[*]}")"
    return 0
  fi
  record container-env PASS "4 ranks agree: $(printf '%s' "$local_env" | tr '\n' ' ' | sed 's/ $//')"
}

# --- rollback assets ---------------------------------------------------------

# Check old unit/drop-in/scripts/old image/weights directory exist.
check_rollback_assets() {
  local dropin_source="$BASE/systemd/dsv41-flash-uncensored.rollback-env.conf"
  local -a problems=()

  if [[ ! -e "$OLD_UNIT" && ! -L "$OLD_UNIT" ]]; then
    problems+=("old unit missing: $OLD_UNIT")
  fi
  if [[ ! -r "$dropin_source" ]]; then
    problems+=("rollback drop-in source missing: $dropin_source")
  fi
  if [[ ! -x "$OLD_START_SH" ]]; then
    problems+=("old start script missing/not executable: $OLD_START_SH")
  fi
  if [[ ! -x "$OLD_STOP_SH" ]]; then
    problems+=("old stop script missing/not executable: $OLD_STOP_SH")
  fi
  if [[ ! -x "$BASE/rollback.sh" ]]; then
    problems+=("rollback.sh missing/not executable: $BASE/rollback.sh")
  fi
  if [[ ! -d "$OLD_WEIGHTS" ]]; then
    problems+=("old weights directory missing: $OLD_WEIGHTS")
  fi
  if ! docker image inspect "$OLD_IMAGE" >/dev/null 2>&1; then
    problems+=("old image missing: $OLD_IMAGE")
  fi
  if (( ${#problems[@]} > 0 )); then
    record rollback-assets FAIL "$(IFS='; '; echo "${problems[*]}")"
    return 0
  fi
  record rollback-assets PASS "old unit, drop-in, old start/stop/rollback scripts, old image ($OLD_IMAGE), weights dir present"
}

# Run systemd-analyze verify on the old unit (if available).
check_old_unit_verify() {
  local output="" rc=0 filtered=""

  if ! have systemd-analyze; then
    record old-unit-verify WARN "systemd-analyze not available; old unit not verified"
    return 0
  fi
  if [[ ! -e "$OLD_UNIT" && ! -L "$OLD_UNIT" ]]; then
    record old-unit-verify FAIL "old unit missing: $OLD_UNIT"
    return 0
  fi
  output="$(systemd-analyze verify "$OLD_UNIT" 2>&1)" || rc=$?
  filtered="$(printf '%s\n' "$output" | grep -E 'dsv41-flash-uncensored(\.service|\.service\.d)?' || true)"
  if (( rc == 0 )); then
    record old-unit-verify PASS "systemd-analyze verify $OLD_UNIT passed"
  elif [[ -n "$filtered" ]]; then
    record old-unit-verify FAIL "systemd-analyze verify reported errors for old unit: $(printf '%s' "$filtered" | head -n2)"
  else
    record old-unit-verify WARN "systemd-analyze verify exited $rc but no errors mention the old unit: $(printf '%s' "$output" | head -n1)"
  fi
}

# --- ring SSH -----------------------------------------------------------------

# Check ring worker SSH reachability using resolved ring addresses.
check_ring_ssh() {
  local host attempt ok transient=0
  local -a unreachable=()
  local -a reachable=()

  if (( ${#WORKER_HOSTS[@]} == 0 )); then
    record ring-ssh FAIL "could not resolve worker hosts from systemctl show Environment or $BASE/scripts/local.sh"
    return 0
  fi
  for host in "${WORKER_HOSTS[@]}"; do
    ok=0
    for (( attempt = 1; attempt <= SSH_RETRIES; attempt++ )); do
      if ssh_target "$host" true >/dev/null 2>&1; then
        ok=1
        (( attempt > 1 )) && transient=1
        break
      fi
      if (( attempt < SSH_RETRIES )); then
        sleep "$SSH_RETRY_DELAY"
      fi
    done
    if (( ok )); then
      reachable+=("$(host_only "$host")")
    else
      unreachable+=("$(host_only "$host")")
    fi
  done
  if (( ${#unreachable[@]} > 0 )); then
    record ring-ssh FAIL "unreachable ring worker(s) via ssh: ${unreachable[*]} (source=$WORKER_SOURCE; reachable: ${reachable[*]:-none})"
  elif (( ${#WORKER_HOSTS[@]} != 3 )); then
    record ring-ssh WARN "reachable ${#reachable[@]} worker(s) (${reachable[*]}) but expected 3 (source=$WORKER_SOURCE)"
  elif (( transient )); then
    record ring-ssh WARN "3 ring workers reachable after retry (transient jitter): ${reachable[*]} (source=$WORKER_SOURCE)"
  else
    record ring-ssh PASS "3 ring workers reachable via ssh: ${reachable[*]} (source=$WORKER_SOURCE)"
  fi
}

# Check the old local.sh worker addresses. The rollback path uses the old unit's
# systemd Environment (WORKER/WORKER2/WORKER3) and never invokes the legacy local.sh,
# so legacy drift is informational PASS once the unit Environment is the resolved
# worker source; only when rollback would have to rely on old local.sh (systemd has
# no worker entries, source != systemd) is legacy drift a WARN.
check_old_local_addresses() {
  local key value host
  local -a old_hosts=()
  local -a ring_hosts=()
  local -a drift=()

  if [[ ! -r "$OLD_LOCAL_SH" ]]; then
    record old-local-addresses WARN "old local.sh missing or unreadable: $OLD_LOCAL_SH"
    return 0
  fi
  for key in WORKER WORKER2 WORKER3; do
    value="$(parse_shell_assignment "$OLD_LOCAL_SH" "$key")"
    [[ -z "$value" ]] || old_hosts+=("$(host_only "$value")")
  done
  for host in "${WORKER_HOSTS[@]}"; do
    ring_hosts+=("$(host_only "$host")")
  done
  for host in "${old_hosts[@]}"; do
    if [[ " ${ring_hosts[*]} " != *" $host "* ]]; then
      drift+=("$host")
    fi
  done
  if (( ${#old_hosts[@]} == 0 )); then
    record old-local-addresses WARN "old local.sh has no WORKER entries: $OLD_LOCAL_SH"
  elif (( ${#drift[@]} > 0 )); then
    if [[ "$WORKER_SOURCE" == "systemd" ]]; then
      record old-local-addresses PASS "old local.sh legacy addresses (${drift[*]}) are unused by rollback: old unit Environment supplies ring workers (${ring_hosts[*]}, source=systemd)"
    else
      record old-local-addresses WARN "old local.sh hardcodes legacy addresses (${drift[*]}) != ring workers (${ring_hosts[*]}) and old unit Environment is unavailable (source=$WORKER_SOURCE); rollback would depend on local.sh"
    fi
  else
    record old-local-addresses PASS "old local.sh worker addresses match ring workers (${ring_hosts[*]})"
  fi
}


# --- firewall whitelist runtime ----------------------------------------------

# Verify DSV41_API (tcp/8888) chain, INPUT jump, service state and release assets.
check_api_whitelist() {
  local -a problems=()
  local rules="" active="" enabled=""

  if [[ "$API_WHITELIST_REQUIRED" != "1" ]]; then
    record api-whitelist WARN "disabled: READINESS_API_WHITELIST_REQUIRED=$API_WHITELIST_REQUIRED (whitelist runtime not checked)"
    return 0
  fi
  [[ -x "$BASE/ops/dsv41-api-whitelist.sh" ]] || problems+=("missing/not executable $BASE/ops/dsv41-api-whitelist.sh")
  [[ -f "$BASE/systemd/dsv41-api-whitelist.service" ]] || problems+=("missing $BASE/systemd/dsv41-api-whitelist.service")
  if have systemctl; then
    active="$(systemctl is-active dsv41-api-whitelist.service 2>/dev/null || true)"
    enabled="$(systemctl is-enabled dsv41-api-whitelist.service 2>/dev/null || true)"
    [[ "$active" == "active" ]] || problems+=("dsv41-api-whitelist.service is '${active:-unknown}' (expected active)")
    case "$enabled" in
      enabled|static|enabled-runtime|"") ;;
      *) problems+=("dsv41-api-whitelist.service enabled='$enabled' (expected enabled)") ;;
    esac
  else
    problems+=("systemctl unavailable")
  fi
  if have "$IPTABLES_BIN"; then
    "$IPTABLES_BIN" -C INPUT -p tcp --dport 8888 -j DSV41_API 2>/dev/null ||
      problems+=("INPUT jump missing: tcp/8888 -> DSV41_API")
    rules="$("$IPTABLES_BIN" -S DSV41_API 2>/dev/null || true)"
    if [[ -z "$rules" ]]; then
      problems+=("chain DSV41_API missing or empty")
    else
      grep -q -- '-A DSV41_API -i lo -j ACCEPT' <<<"$rules" || problems+=("DSV41_API missing '-i lo ACCEPT'")
      grep -q -- '-A DSV41_API -s 10.0.0.0/8 -j ACCEPT' <<<"$rules" || problems+=("DSV41_API missing 10.0.0.0/8 ACCEPT")
      grep -q -- '-A DSV41_API -s 192.168.0.0/16 -j ACCEPT' <<<"$rules" || problems+=("DSV41_API missing 192.168.0.0/16 ACCEPT")
      grep -q -- '-A DSV41_API -j DROP' <<<"$rules" || problems+=("DSV41_API missing DROP")
    fi
  else
    problems+=("iptables unavailable: $IPTABLES_BIN (set READINESS_API_WHITELIST_REQUIRED=0 on hosts without it)")
  fi
  if (( ${#problems[@]} > 0 )); then
    record api-whitelist FAIL "$(IFS='; '; echo "${problems[*]}")"
  else
    record api-whitelist PASS "DSV41_API chain rules + INPUT tcp/8888 jump + dsv41-api-whitelist.service active/enabled + release assets present"
  fi
}

# Verify DSV41_HOST chain, INPUT jumps for host ports, service state and assets.
check_host_whitelist() {
  local -a problems=()
  local rules="" active="" enabled="" port

  if [[ "$HOST_WHITELIST_REQUIRED" != "1" ]]; then
    record host-whitelist WARN "disabled: READINESS_HOST_WHITELIST_REQUIRED=$HOST_WHITELIST_REQUIRED (whitelist runtime not checked)"
    return 0
  fi
  [[ -x "$BASE/ops/dsv41-host-whitelist.sh" ]] || problems+=("missing/not executable $BASE/ops/dsv41-host-whitelist.sh")
  [[ -f "$BASE/systemd/dsv41-host-whitelist.service" ]] || problems+=("missing $BASE/systemd/dsv41-host-whitelist.service")
  if have systemctl; then
    active="$(systemctl is-active dsv41-host-whitelist.service 2>/dev/null || true)"
    enabled="$(systemctl is-enabled dsv41-host-whitelist.service 2>/dev/null || true)"
    [[ "$active" == "active" ]] || problems+=("dsv41-host-whitelist.service is '${active:-unknown}' (expected active)")
    case "$enabled" in
      enabled|static|enabled-runtime|"") ;;
      *) problems+=("dsv41-host-whitelist.service enabled='$enabled' (expected enabled)") ;;
    esac
  else
    problems+=("systemctl unavailable")
  fi
  if have "$IPTABLES_BIN"; then
    for port in "${HOST_WHITELIST_PORTS[@]}"; do
      "$IPTABLES_BIN" -C INPUT -p tcp --dport "$port" -j DSV41_HOST 2>/dev/null ||
        problems+=("INPUT jump missing: tcp/$port -> DSV41_HOST")
    done
    rules="$("$IPTABLES_BIN" -S DSV41_HOST 2>/dev/null || true)"
    if [[ -z "$rules" ]]; then
      problems+=("chain DSV41_HOST missing or empty")
    else
      grep -Eq -- 'conntrack --ctstate (ESTABLISHED,RELATED|RELATED,ESTABLISHED) -j ACCEPT' <<<"$rules" ||
        problems+=("DSV41_HOST missing ESTABLISHED,RELATED ACCEPT")
      grep -q -- '-A DSV41_HOST -i lo -j ACCEPT' <<<"$rules" || problems+=("DSV41_HOST missing '-i lo ACCEPT'")
      grep -q -- '-A DSV41_HOST -s 10.0.0.0/8 -j ACCEPT' <<<"$rules" || problems+=("DSV41_HOST missing 10.0.0.0/8 ACCEPT")
      grep -q -- '-A DSV41_HOST -s 192.168.0.0/16 -j ACCEPT' <<<"$rules" || problems+=("DSV41_HOST missing 192.168.0.0/16 ACCEPT")
      grep -q -- '-A DSV41_HOST -j DROP' <<<"$rules" || problems+=("DSV41_HOST missing DROP")
    fi
  else
    problems+=("iptables unavailable: $IPTABLES_BIN (set READINESS_HOST_WHITELIST_REQUIRED=0 on hosts without it)")
  fi
  if (( ${#problems[@]} > 0 )); then
    record host-whitelist FAIL "$(IFS='; '; echo "${problems[*]}")"
  else
    record host-whitelist PASS "DSV41_HOST chain rules + INPUT jumps tcp/${HOST_WHITELIST_PORTS[*]} + dsv41-host-whitelist.service active/enabled + release assets present"
  fi
}

# --- manifest / rollback dry-run / RTO ---------------------------------------

# Map a manifest path to a path relative to BASE. Prints empty for skipped paths.
map_manifest_path() {
  local raw="${1:?path required}"

  case "$raw" in
    /root/route-a-1214/*) printf '%s\n' "${raw#/root/route-a-1214/}" ;;
    /root/upgrade-1214/route-a/release/route-a/*) printf '%s\n' "${raw#/root/upgrade-1214/route-a/release/route-a/}" ;;
    /etc/systemd/system/*) printf '%s\n' "$raw" ;;
    ./*) printf '%s\n' "${raw#./}" ;;
    /*) printf '\n' ;;
    *) printf '%s\n' "$raw" ;;
  esac
}

# Verify rollback.sh, unit and scripts against state/deploy-manifest.sha256.
check_manifest() {
  local line hash raw rel target actual verified=0 skipped=0
  local covered_rollback=0 covered_unit=0 covered_scripts=0
  local -a problems=()
  local -a missing_coverage=()

  if [[ ! -f "$MANIFEST_FILE" ]]; then
    if [[ "$MANIFEST_REQUIRED" == "1" ]]; then
      record manifest FAIL "deploy-manifest missing: $MANIFEST_FILE (READINESS_MANIFEST_REQUIRED=1)"
    else
      record manifest WARN "deploy-manifest missing: $MANIFEST_FILE (release-route-a.sh --apply has not generated it yet; set READINESS_MANIFEST_REQUIRED=1 to fail)"
    fi
    return 0
  fi
  while IFS= read -r line || [[ -n "$line" ]]; do
    line="${line%$'\r'}"
    [[ -n "$line" ]] || continue
    [[ "$line" =~ ^[[:space:]]*# ]] && continue
    if [[ ! "$line" =~ ^([0-9a-fA-F]{64})[[:space:]]+\*?(.+)$ ]]; then
      continue
    fi
    hash="${BASH_REMATCH[1],,}"
    raw="${BASH_REMATCH[2]}"
    raw="${raw%"${raw##*[![:space:]]}"}"
    rel="$(map_manifest_path "$raw")"
    if [[ -z "$rel" ]]; then
      skipped=$((skipped + 1))
      continue
    fi
    verified=$((verified + 1))
    case "$rel" in
      rollback.sh) covered_rollback=1 ;;
      systemd/dsv41-route-a.service|/etc/systemd/system/dsv41-route-a.service) covered_unit=1 ;;
      scripts/*.sh) covered_scripts=1 ;;
    esac
    if [[ "$rel" == /etc/systemd/system/* ]]; then
      target="$rel"
    else
      target="$BASE/$rel"
    fi
    if [[ ! -f "$target" ]]; then
      problems+=("missing file: $rel")
      continue
    fi
    actual="$(sha256sum "$target" 2>/dev/null | awk '{print $1}')"
    actual="${actual,,}"
    if [[ "$actual" != "$hash" ]]; then
      problems+=("sha256 mismatch: $rel")
    fi
  done <"$MANIFEST_FILE"

  if (( verified == 0 )); then
    record manifest FAIL "manifest $MANIFEST_FILE has no parseable sha256sum entries"
    return 0
  fi
  if (( ${#problems[@]} > 0 )); then
    record manifest FAIL "manifest mismatch ($(IFS='; '; echo "${problems[*]:0:4}")); verified=$verified skipped=$skipped"
    return 0
  fi
  (( covered_rollback )) || missing_coverage+=("rollback.sh")
  (( covered_unit )) || missing_coverage+=("systemd/dsv41-route-a.service")
  (( covered_scripts )) || missing_coverage+=("scripts/*.sh")
  if (( ${#missing_coverage[@]} > 0 )); then
    record manifest WARN "verified $verified entries but manifest does not cover: ${missing_coverage[*]}"
    return 0
  fi
  record manifest PASS "manifest matches $verified entries (rollback.sh, installed unit /etc/systemd/system, scripts covered; skipped=$skipped)"
}

# Call rollback.sh --dry-run (read-only) and summarize.
check_rollback_dry_run() {
  local output="" rc=0

  if [[ "$ROLLBACK_DRY_RUN" != "1" ]]; then
    return 0
  fi
  if [[ ! -x "$BASE/rollback.sh" ]]; then
    record rollback-dry-run FAIL "rollback.sh missing or not executable: $BASE/rollback.sh"
    return 0
  fi
  output="$(timeout 30 "$BASE/rollback.sh" --dry-run 2>&1)" || rc=$?
  if (( rc == 0 )); then
    record rollback-dry-run PASS "rollback.sh --dry-run exited 0 (no changes)"
  else
    record rollback-dry-run FAIL "rollback.sh --dry-run exited $rc: $(printf '%s' "$output" | head -n2)"
  fi
}

# Check state/rto-baseline.json exists, is valid, and is fresh.
check_rto_baseline() {
  local result=""

  if [[ ! -f "$RTO_BASELINE_FILE" ]]; then
    record rto-baseline WARN "no RTO baseline recorded at $RTO_BASELINE_FILE; record maintenance drills into this file"
    return 0
  fi
  if ! have python3; then
    record rto-baseline WARN "python3 unavailable; cannot validate $RTO_BASELINE_FILE"
    return 0
  fi
  result="$(python3 - "$RTO_BASELINE_FILE" "$RTO_MAX_AGE_DAYS" <<'PY' 2>/dev/null || echo "invalid: parse error"
import json
import sys
import time
from datetime import datetime

path, max_age = sys.argv[1], float(sys.argv[2])
try:
    with open(path, encoding="utf-8") as fh:
        data = json.load(fh)
except Exception as exc:
    print("invalid: %s" % exc)
    sys.exit(0)
if not isinstance(data, dict):
    print("invalid: not a JSON object")
    sys.exit(0)
try:
    cold = float(data.get("cold_start_seconds"))
    rollback = float(data.get("rollback_seconds"))
    samples = int(data.get("samples", 0))
    models_status = int(data.get("models_http_status", 0))
    key_restored = data.get("key_restored_from_backup")
    stop_started = str(data.get("stop_started_at") or "")
    ready_at = str(data.get("ready_at") or "")
    failure_reason = data.get("failure_reason")
except Exception:
    print("invalid: required fields missing (cold/rollback seconds, samples, timestamps, models_http_status, key_restored_from_backup, failure_reason)")
    sys.exit(0)
if cold <= 0 or rollback <= 0 or samples < 3:
    print("invalid: cold_start_seconds=%s rollback_seconds=%s samples=%s (require >0 and >=3 samples)" % (cold, rollback, samples))
    sys.exit(0)
rto_limit = 180.0
if cold > rto_limit or rollback > rto_limit:
    print("invalid: cold_start_seconds=%s rollback_seconds=%s exceed RTO limit %.0fs (3min)" % (cold, rollback, rto_limit))
    sys.exit(0)
if not isinstance(key_restored, bool) or not isinstance(failure_reason, str) or not stop_started or not ready_at:
    print("invalid: key_restored_from_backup/failure_reason/timestamps missing or wrong type")
    sys.exit(0)
try:
    t_stop = datetime.fromisoformat(stop_started.replace("Z", "+00:00"))
    t_ready = datetime.fromisoformat(ready_at.replace("Z", "+00:00"))
except Exception:
    print("invalid: stop_started_at/ready_at not ISO-8601")
    sys.exit(0)
if t_ready < t_stop:
    print("invalid: ready_at precedes stop_started_at")
    sys.exit(0)
if key_restored:
    if models_status != 200 or failure_reason:
        print("invalid: successful drill requires models_http_status=200 and empty failure_reason")
        sys.exit(0)
elif not failure_reason.strip():
    print("invalid: failed drill requires a non-empty failure_reason")
    sys.exit(0)
updated = str(data.get("updated_at") or "")
age_days = -1.0
try:
    parsed = datetime.fromisoformat(updated.replace("Z", "+00:00"))
    now = datetime.now(parsed.tzinfo) if parsed.tzinfo else datetime.now()
    age_days = max(0.0, (now - parsed).total_seconds() / 86400.0)
except Exception:
    age_days = -1.0
if age_days < 0:
    print("invalid: updated_at not ISO-8601 (%s)" % updated)
elif age_days > max_age:
    print("stale: age=%.1fd > %.0fd cold_start_seconds=%.1f rollback_seconds=%.1f samples=%d" % (age_days, max_age, cold, rollback, samples))
else:
    print("ok: age=%.1fd cold_start_seconds=%.1f rollback_seconds=%.1f samples=%d models=%d updated_at=%s" % (age_days, cold, rollback, samples, models_status, updated))
PY
)"
  case "$result" in
    ok:*) record rto-baseline PASS "RTO baseline ${result#ok: }" ;;
    stale:*) record rto-baseline WARN "RTO baseline stale ${result#stale: }" ;;
    *) record rto-baseline WARN "RTO baseline invalid: ${result#invalid: }" ;;
  esac
}

# Write state/readiness-status.json atomically, backing up the previous copy.
# Args: $1 — overall; $2 — exit code; $3 — duration seconds.
write_status() {
  local overall="${1:?overall required}"
  local exit_code="${2:?exit required}"
  local duration="${3:?duration required}"

  mkdir -p "$STATE_DIR" || return 1
  if [[ -f "$STATUS_FILE" ]]; then
    cp -p "$STATUS_FILE" "$STATUS_FILE.bak" 2>/dev/null || true
  fi
  STATUS_TMP="$(mktemp "$STATE_DIR/.readiness-status.XXXXXX")" || return 1
  if ! READINESS_TSV="$CHECKS_TSV" READINESS_OVERALL="$overall" READINESS_EXIT="$exit_code" \
    READINESS_DURATION="$duration" READINESS_STARTED_AT="$STARTED_AT" READINESS_BASE="$BASE" \
    READINESS_MANIFEST_PATH="$MANIFEST_FILE" READINESS_RTO_PATH="$RTO_BASELINE_FILE" \
    READINESS_PASS="$PASS_COUNT" READINESS_WARN="$WARN_COUNT" READINESS_FAIL="$FAIL_COUNT" \
    python3 - "$STATUS_TMP" <<'PY'
import json
import os
import sys

rows = []
with open(os.environ["READINESS_TSV"], encoding="utf-8") as fh:
    for line in fh:
        parts = line.rstrip("\n").split("\t", 2)
        if len(parts) != 3:
            continue
        rows.append({"id": parts[0], "status": parts[1], "detail": parts[2]})
rto = None
rto_path = os.environ.get("READINESS_RTO_PATH", "")
if os.path.isfile(rto_path):
    try:
        with open(rto_path, encoding="utf-8") as fh:
            rto = json.load(fh)
    except Exception:
        rto = "invalid"
doc = {
    "schema": 1,
    "tool": "recovery-readiness",
    "generated_at": __import__("datetime").datetime.now().astimezone().isoformat(timespec="seconds"),
    "started_at": os.environ.get("READINESS_STARTED_AT", ""),
    "base": os.environ.get("READINESS_BASE", ""),
    "overall": os.environ["READINESS_OVERALL"],
    "exit_code": int(os.environ["READINESS_EXIT"]),
    "duration_seconds": float(os.environ["READINESS_DURATION"]),
    "counts": {
        "pass": int(os.environ["READINESS_PASS"]),
        "warn": int(os.environ["READINESS_WARN"]),
        "fail": int(os.environ["READINESS_FAIL"]),
    },
    "checks": rows,
    "manifest": os.environ.get("READINESS_MANIFEST_PATH", ""),
    "rto_baseline_file": rto_path,
    "rto_baseline": rto,
}
with open(sys.argv[1], "w", encoding="utf-8") as fh:
    json.dump(doc, fh, ensure_ascii=False, indent=2)
    fh.write("\n")
PY
  then
    rm -f "$STATUS_TMP" 2>/dev/null || true
    STATUS_TMP=""
    return 1
  fi
  chmod 0644 "$STATUS_TMP" 2>/dev/null || true
  if ! mv -f "$STATUS_TMP" "$STATUS_FILE"; then
    rm -f "$STATUS_TMP" 2>/dev/null || true
    STATUS_TMP=""
    return 1
  fi
  STATUS_TMP=""
  return 0
}

# Entry point.
main() {
  local overall exit_code duration

  if ! have python3; then
    printf 'FAIL recovery-readiness: python3 is required for status JSON\n' >&2
    exit 2
  fi
  if ! acquire_lock; then
    printf 'WARN recovery-readiness: busy-skip (lock %s held by another run); no status written\n' "$LOCK_FILE"
    exit 1
  fi
  trap cleanup_on_exit EXIT

  resolve_ring_workers

  check_key_live
  check_key_backup
  check_engram_files
  check_engine_sha
  check_container_env
  check_rollback_assets
  check_old_unit_verify
  check_ring_ssh
  check_old_local_addresses
  check_manifest
  check_rollback_dry_run
  check_rto_baseline
  check_api_whitelist
  check_host_whitelist

  duration="$(awk -v start="$START_EPOCH" -v end="$(date +%s)" 'BEGIN { printf "%.0f", end - start }')"
  if (( FAIL_COUNT > 0 )); then
    overall="FAIL"
    exit_code=2
  elif (( WARN_COUNT > 0 )); then
    overall="WARN"
    exit_code=1
  else
    overall="PASS"
    exit_code=0
  fi
  if ! write_status "$overall" "$exit_code" "$duration"; then
    printf 'FAIL recovery-readiness: could not write %s\n' "$STATUS_FILE" >&2
    printf 'FAIL recovery-readiness: %s (%s pass, %s warn, %s fail, %ss)\n' "$overall" "$PASS_COUNT" "$WARN_COUNT" "$FAIL_COUNT" "$duration"
    exit 2
  fi
  printf '%s recovery-readiness: %s (%s pass, %s warn, %s fail, %ss; status=%s)\n' \
    "$overall" "$overall" "$PASS_COUNT" "$WARN_COUNT" "$FAIL_COUNT" "$duration" "$STATUS_FILE"
  if have logger; then
    logger -t dsv41-readiness -- "$overall pass=$PASS_COUNT warn=$WARN_COUNT fail=$FAIL_COUNT duration=${duration}s" 2>/dev/null || true
  fi
  exit "$exit_code"
}

main "$@"
