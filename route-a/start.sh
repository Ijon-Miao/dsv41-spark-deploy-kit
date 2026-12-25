#!/usr/bin/env bash
# -----------------------------------------------------------------------------
# start.sh — start the 4-Spark TP4 1214 service with TensorFold's native engine
# and the route-a NVMe prompt cache patch (isolated under /root/route-a-1214).
#
# Uses the existing 1214-Uncensored image and checkpoint unchanged; only the
# patched tensorfold binaries under $ENGINE_BIN_DIR are mounted read-only at
# /opt/tensorfold, and $PROMPT_DISK_HOST_DIR is bind-mounted read-write at
# $PROMPT_DISK_DIR for the 4 ranks' local NVMe prompt snapshots.
#
# Usage:
#   ./start.sh [restart] [extra tensorfold-native serve args]
#   DRY_RUN=1 ./start.sh        print the discovered links and docker commands
#   PREPARE=0 ./start.sh        always used: preparation is disabled here
#   START_LOCK_CHECK_ONLY=1     fixture hook: exit after recovery.lock / active_lease
#                               validation (before docker/ssh work; tests only)
#
# Shared lock contract: after state/start.lock this script acquires
# state/recovery.lock non-blocking (fd 7) for the duration of the start, so it
# serializes against recovery-controller/rollback/manual stop. A busy lock fails
# loudly (recovery action in progress). It then checks state/recovery.json
# active_lease: an unexpired lease with action=restart is allowed only when
# INVOCATION_ID is set (started by controller's systemctl restart); a manual
# start (no INVOCATION_ID) or a non-restart lease (e.g. rollback) is refused.
# The controller releases its flock before systemctl restart and holds only the
# lease, so start.sh can take the lock without deadlocking.
#
# Settings come from the environment, scripts/local.sh or ./.env; defaults and
# notes are in scripts/config.sh. Stop the service with ./stop.sh.
# -----------------------------------------------------------------------------
set -euo pipefail
SCRIPT_DIR="$(cd -- "$(dirname -- "$(readlink -f "${BASH_SOURCE[0]}")")" && pwd -P)"
cd "$SCRIPT_DIR"
export FABRIC_EXPECT="${FABRIC_EXPECT:-mesh}"
source ./scripts/config.sh
source ./scripts/nodes.sh

readonly DEFAULT_WAIT_TIMEOUT=600
readonly DEFAULT_WORKER_WAIT_TIMEOUT=300
readonly DEFAULT_LAUNCH_ATTEMPTS=3
readonly DEFAULT_LAUNCH_RETRY_DELAY=5
readonly STEP_COUNT=5
readonly MIN_AVAILABLE_GIB=100
readonly READY_POLL_SECONDS=5
readonly CURL_MAX_TIME_SECONDS=5
readonly SMOKE_MAX_TIME_SECONDS=300
readonly SMOKE_MAX_TOKENS=16
readonly API_KEY_DIRECTORY="${API_KEY_DIRECTORY:-/run/dsv41-flash}"
readonly API_KEY_FILE="${API_KEY_FILE:-${API_KEY_DIRECTORY}/api-key}"
readonly API_KEY_BACKUP_DIR="${API_KEY_BACKUP_DIR:-${STATE_DIR:?}/secrets}"
readonly API_KEY_BACKUP_FILE="${API_KEY_BACKUP_FILE:-${API_KEY_BACKUP_DIR}/api-key}"
readonly REQUIRED_PARALLEL_LIMIT=16
readonly -a RUN_ARGS=(
  --gpus all
  --ipc=host
  --network host
  --ulimit memlock=-1
  --ulimit stack=67108864
  --cap-add IPC_LOCK
  --device /dev/infiniband
)

WAIT_TIMEOUT="${WAIT_TIMEOUT:-$DEFAULT_WAIT_TIMEOUT}"
WORKER_WAIT_TIMEOUT="${WORKER_WAIT_TIMEOUT:-$DEFAULT_WORKER_WAIT_TIMEOUT}"
LAUNCH_ATTEMPTS="${LAUNCH_ATTEMPTS:-$DEFAULT_LAUNCH_ATTEMPTS}"
LAUNCH_RETRY_DELAY="${LAUNCH_RETRY_DELAY:-$DEFAULT_LAUNCH_RETRY_DELAY}"
MODE="start"
DRY=0
API_HOST=""
URL=""
SERVICE_KEY=""
B=""
M=""
G=""
D=""
R=""
STEPS="$STEP_COUNT"
LOGS_PID=""
NODE_ORDER=""
MODEL_ARG=""
FOLLOW=""
DATA=""
KIT=""
declare -a ENGINE_ENV=()
declare -a LOCAL_RANKS=()
declare -a SERVE_EXTRA_ARGS=()
declare -a LAUNCHED_WORKER_RANKS=()

# Print the header comment block as usage text.
usage() {
  awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0"
}

# Acquire state/recovery.lock (fd 7, non-blocking) and validate active_lease.
# Controller action timing: the controller releases its flock before running
# `systemctl restart` and holds only active_lease(action=restart), so this
# script can take the lock here and allow the start when INVOCATION_ID is set.
# Manual starts (no INVOCATION_ID) or non-restart leases are refused.
acquire_recovery_guard() {
  local lease_info="" owner="" action="" expires="" lease_pid=""
  local attempts="${START_RECOVERY_LOCK_ATTEMPTS:-25}"
  local delay="${START_RECOVERY_LOCK_DELAY:-0.2}"
  local attempt=0

  mkdir -p "$STATE_DIR" 2>/dev/null || true
  exec 7>>"$STATE_DIR/recovery.lock"
  # A systemd restart triggers OnFailure/logging helpers that only hold the shared lock for a few milliseconds;
  # retry briefly so those short critical sections never make start.sh fail while a real recovery/rollback action
  # (which holds the lock for its whole duration) still fails loudly after the retry window.
  while ! flock -n 7; do
    attempt=$((attempt + 1))
    if (( attempt >= attempts )); then
      die "recovery action in progress: state/recovery.lock is held by recovery-controller/rollback/stop; wait for it to finish and retry"
    fi
    sleep "$delay"
  done
  RECOVERY_LOCK_KIND="flock"
  if [[ -f "$STATE_DIR/recovery.json" ]]; then
    if ! lease_info="$(STATE_FILE="$STATE_DIR/recovery.json" python3 - <<'PY'
import json
import os
import sys
import time

path = os.environ["STATE_FILE"]
try:
    with open(path, encoding="utf-8") as fh:
        doc = json.load(fh)
except Exception:
    print("CORRUPT")
    sys.exit(0)
if not isinstance(doc, dict):
    print("CORRUPT")
    sys.exit(0)
lease = doc.get("active_lease")
if not isinstance(lease, dict):
    sys.exit(0)
try:
    expires = int(lease.get("expires_epoch") or 0)
except Exception:
    expires = 0
if expires <= int(time.time()):
    sys.exit(0)
print("%s|%s|%s|%s" % (lease.get("owner") or "?", lease.get("action") or "?", expires, lease.get("pid") or "?"))
PY
)"; then
      warn "could not read state/recovery.json; proceeding without active_lease check"
      lease_info=""
    fi
  fi
  case "$lease_info" in
    CORRUPT)
      warn "state/recovery.json is corrupt; proceeding without active_lease check"
      lease_info=""
      ;;
  esac
  if [[ -n "$lease_info" ]]; then
    IFS='|' read -r owner action expires lease_pid <<<"$lease_info" || true
    if [[ "$action" == "restart" && -n "${INVOCATION_ID:-}" ]]; then
      log "Recovery controller restart lease active (owner=$owner action=$action expires=$expires pid=$lease_pid); INVOCATION_ID is set: continuing start"
    else
      die "recovery action in progress: active lease owner=$owner action=$action expires=$expires pid=$lease_pid; wait for it to finish and retry (manual start is refused while a recovery lease is active)"
    fi
  fi
  return 0
}

# Parse CLI mode and help flag.
# Args: "$@" — optional "restart", -h/--help, and extra serve arguments.
parse_cli() {
  SERVE_EXTRA_ARGS=("$@")
  case "${1:-}" in
    restart)
      MODE="restart"
      SERVE_EXTRA_ARGS=("${SERVE_EXTRA_ARGS[@]:1}")
      ;;
    help|-h|--help)
      usage
      exit 0
      ;;
  esac
}

# Validate serving settings before any side effect.
validate_settings() {
  local variable_name

  for variable_name in CONTEXT POOL PARALLEL ROUND_ROWS MAX_TOKENS; do
    [[ "${!variable_name}" =~ ^[1-9][0-9]*$ ]] || die "$variable_name is a positive count, not ${!variable_name}"
  done
  (( CONTEXT <= DEFAULT_CONTEXT )) || die "CONTEXT is at most 1048576 (the model's window), not $CONTEXT"
  (( POOL >= CONTEXT )) || die "POOL ($POOL) holds every stream's positions together: at least CONTEXT ($CONTEXT)"
  (( PARALLEL <= REQUIRED_PARALLEL_LIMIT )) || die "PARALLEL is 1 to $REQUIRED_PARALLEL_LIMIT, not $PARALLEL"
  [[ "$SERVED_K" =~ ^(solo|all|off)$ ]] || die "SERVED_K is solo, all or off, not $SERVED_K"
  for variable_name in THINKING DRAFTS VISION RDMA GRAPHS SIDE PREFETCH ENGRAM_AIO ENGRAM_PACKED ENGRAM_OWNED ENGRAM_INSTREAM RANK_LOCAL; do
    [[ "${!variable_name}" =~ ^[01]$ ]] || die "$variable_name is 0 or 1, not ${!variable_name}"
  done
  [[ "$ENGRAM_CACHE_MIB" =~ ^[0-9]+$ ]] || die "ENGRAM_CACHE_MIB is a count of MiB, not $ENGRAM_CACHE_MIB"
  [[ "$ENGRAM_INSTREAM" == 0 || ( "$ENGRAM_PACKED" == 1 && "$ENGRAM_AIO" == 1 ) ]] ||
    die "ENGRAM_INSTREAM=1 needs ENGRAM_PACKED=1 and ENGRAM_AIO=1"
  [[ -n "${ENGINE_BIN_DIR:-}" ]] || die "ENGINE_BIN_DIR is not set (scripts/local.sh)"
  [[ -n "${PROMPT_DISK_HOST_DIR:-}" ]] || die "PROMPT_DISK_HOST_DIR is not set (scripts/local.sh)"
  [[ -n "${PROMPT_DISK_DIR:-}" ]] || die "PROMPT_DISK_DIR is not set (scripts/local.sh)"
  [[ "${PROMPT_DISK_GIB:-}" =~ ^[1-9][0-9]*$ ]] || die "PROMPT_DISK_GIB is a positive GiB count, not ${PROMPT_DISK_GIB:-}"
  [[ -n "${PROMPT_DISK_TAG:-}" ]] || die "PROMPT_DISK_TAG is not set (scripts/local.sh)"
  [[ -n "${ENGRAM_HOST_DIR:-}" ]] || die "ENGRAM_HOST_DIR is not set (scripts/local.sh)"
  [[ "$LAUNCH_ATTEMPTS" =~ ^[1-9][0-9]*$ ]] || die "LAUNCH_ATTEMPTS is a positive count, not $LAUNCH_ATTEMPTS"
  [[ "$LAUNCH_RETRY_DELAY" =~ ^[0-9]+$ ]] || die "LAUNCH_RETRY_DELAY is a non-negative count, not $LAUNCH_RETRY_DELAY"
}

# Set terminal colour variables and print the banner/title.
init_terminal() {
  if [[ -t 1 ]]; then
    B=$'\033[1m'
    M=$'\033[1;35m'
    G=$'\033[1;32m'
    D=$'\033[2m'
    R=$'\033[0m'
  else
    B=""
    M=""
    G=""
    D=""
    R=""
  fi
  # shellcheck source=scripts/banner.sh
  source ./scripts/banner.sh
  echo
  banner
  printf '\n%s  Mia'"'"'s TensorFold Start Script%s\n' "$M" "$R"
  printf '%s  %s · 4 x DGX Spark · %s at once · %s-token window · %s · port %s · route-a disk %s GiB%s\n\n' \
    "$D" "$MODEL_ID" "$PARALLEL" "$CONTEXT" "$MODEL_FORMAT" "$PORT" "$PROMPT_DISK_GIB" "$R"
}

# Print one numbered step heading.
# Args: $1 — step number; $2 — description.
step() {
  local number="${1:?step number required}"
  local description="${2:?description required}"

  printf '%s[%s/%s]%s %s%s%s\n' "$M" "$number" "$STEPS" "$R" "$B" "$description" "$R"
}

# Authenticated curl against the local API.
api_curl() {
  curl -H "Authorization: Bearer $SERVICE_KEY" "$@"
}

# True when rank 0's container is running on this Spark.
running_here() {
  [[ "$(docker inspect -f '{{.State.Running}}' "$CONTAINER_NAME" 2>/dev/null)" == "true" ]]
}

# True when rank $1's container is running on its worker.
running_worker() {
  local rank="${1:?rank required}"

  [[ "$(worker "$rank" docker inspect -f '{{.State.Running}}' "$CONTAINER_NAME" 2>/dev/null)" == "true" ]]
}

# True when all four rank containers are running.
all_running() {
  local rank

  running_here || return 1
  for rank in 1 2 3; do
    running_worker "$rank" || return 1
  done
}

# Atomically copy secret material with mode $3 and a 0700 parent directory.
# Never prints file contents and never passes them as command arguments.
# Args: $1 — source file; $2 — destination file; $3 — octal mode.
atomic_install_secret() {
  local source="${1:?source required}"
  local destination="${2:?destination required}"
  local mode="${3:?mode required}"
  local directory temp_file

  directory="$(dirname -- "$destination")"
  [[ ! -L "$directory" && ! -L "$destination" ]] ||
    die "refusing to write a secret through a symlink: $destination"
  mkdir -p -- "$directory" || die "cannot create secret directory: $directory"
  chmod 0700 -- "$directory" || die "cannot set mode 0700 on secret directory: $directory"
  (( EUID != 0 )) || chown root:root -- "$directory" || die "cannot set owner on secret directory: $directory"
  temp_file="$(mktemp "${directory}/.${destination##*/}.XXXXXX")" ||
    die "cannot create temporary secret file in $directory"
  if ! cat -- "$source" > "$temp_file"; then
    rm -f -- "$temp_file"
    die "cannot copy API key material into $destination"
  fi
  chmod "$mode" -- "$temp_file" || {
    rm -f -- "$temp_file"
    die "cannot set mode $mode on temporary secret file for $destination"
  }
  if (( EUID == 0 )); then
    chown root:root -- "$temp_file" || {
      rm -f -- "$temp_file"
      die "cannot set owner on temporary secret file for $destination"
    }
  fi
  mv -f -- "$temp_file" "$destination" || {
    rm -f -- "$temp_file"
    die "cannot atomically replace secret file: $destination"
  }
}

# Ensure the shared API key is readable, persist it to the 0700/0600 backup on
# every start, and restore the live tmpfs copy from that backup after a cold boot.
# Never generates, rotates, prints, or logs the key value.
ensure_api_key() {
  local backup_key=""

  SERVICE_KEY=""
  if [[ -r "$API_KEY_FILE" ]]; then
    SERVICE_KEY="$(cat -- "$API_KEY_FILE" 2>/dev/null || true)"
  fi
  if [[ -n "$SERVICE_KEY" ]]; then
    if (( DRY )); then
      log "API key: read live key file $API_KEY_FILE; DRY_RUN=1 leaves the persistent backup unchanged"
    else
      atomic_install_secret "$API_KEY_FILE" "$API_KEY_BACKUP_FILE" 0600
      log "API key: read live key file; persistent backup synchronized at $API_KEY_BACKUP_FILE (0600)"
    fi
    return 0
  fi

  if [[ -r "$API_KEY_BACKUP_FILE" ]]; then
    backup_key="$(cat -- "$API_KEY_BACKUP_FILE" 2>/dev/null || true)"
  fi
  if [[ -z "$backup_key" ]]; then
    die "cannot read API key: $API_KEY_FILE is missing or empty and persistent backup $API_KEY_BACKUP_FILE is missing or empty (refusing to generate or rotate it; start the original 1214-Uncensored service first or restore the backup)"
  fi
  SERVICE_KEY="$backup_key"
  if (( DRY )); then
    log "API key: live key file $API_KEY_FILE is missing or empty; DRY_RUN=1 would restore it from $API_KEY_BACKUP_FILE"
  else
    atomic_install_secret "$API_KEY_BACKUP_FILE" "$API_KEY_FILE" 0600
    log "API key: restored $API_KEY_FILE from persistent backup (0600)"
  fi
}

# If the service already runs and no restart was requested, leave it alone.
check_already_running() {
  if (( ! DRY )) && [[ "$MODE" == "start" ]] && all_running; then
    log "$CONTAINER_NAME is already running on all 4 Sparks (port $PORT): nothing to do. $(launcher "$FABRIC_EXPECT") restart restarts it, ./stop.sh stops it."
    exit 0
  fi
}

# Step 1: verify the existing image, route-a engine artifacts and prompt disk directory.
prepare_environment() {
  local path

  step 1 "Setup: existing 1214-Uncensored image, route-a engine artifacts and prompt disk directory"
  [[ -d "$ENGINE_BIN_DIR" ]] || die "route-a engine directory missing: $ENGINE_BIN_DIR"
  for path in "$ENGINE_BIN_DIR/native/bin/tensorfold-native" "$ENGINE_BIN_DIR/bin/tf-dsv41-lanes" "$ENGINE_BIN_DIR/lib/libtfgrammar.so"; do
    [[ -r "$path" ]] || die "route-a engine artifact missing: $path"
  done
  [[ -d "$PROMPT_DISK_HOST_DIR" ]] || die "prompt disk directory missing: $PROMPT_DISK_HOST_DIR"
  [[ -d "$ENGRAM_HOST_DIR" ]] || die "rank0 Engram table directory missing: $ENGRAM_HOST_DIR"
  docker image inspect "$IMAGE" >/dev/null 2>&1 || (( DRY )) || die "image $IMAGE missing: route-a uses the existing 1214-Uncensored image"
  MODEL_ARG="$(model_in_container)"
  log "Ready: $IMAGE + route-a engine under $ENGINE_BIN_DIR; checkpoint $MODEL_ID @ $(snapshot_rev | cut -c1-8); prompt disk $PROMPT_DISK_HOST_DIR -> $PROMPT_DISK_DIR ($PROMPT_DISK_GIB GiB, tag $PROMPT_DISK_TAG)"
}

# Step 2: detect links, stop stale containers, check port and free memory.
check_runtime_environment() {
  local rank here_gb worker_gb

  step 2 "Checks: links, previous server, port, memory"
  detect_links
  NODE_ORDER="$(node_order)"
  log "Fabric: $FABRIC; rendezvous $MASTER_ADDR:$MASTER_PORT; 2D nodes by NCCL rank: $NODE_ORDER"
  for rank in 0 1 2 3; do
    log "  rank $rank ($( (( rank == 0 )) && echo this node || worker_host "$rank")): RoCE ${NODE_HCAS[$rank]} (GID ${NODE_GID[$rank]:-per device})$( (( rank == 0 )) || echo ", NFS from ${LINK_HEAD_ADDR[$rank]:-?}")"
  done
  if (( ! DRY )); then
    if running_here || running_worker 1 || running_worker 2 || running_worker 3; then
      # start.sh holds state/recovery.lock: tell stop.sh not to take it or mark maintenance.
      RECOVERY_LOCK_HELD=1 ./stop.sh
    fi
    docker rm -f "$CONTAINER_NAME" >/dev/null 2>&1 || true
    for rank in 1 2 3; do
      worker "$rank" "docker rm -f '$CONTAINER_NAME' >/dev/null 2>&1; true"
    done
    if ss -ltn "sport = :$PORT" 2>/dev/null | grep -q LISTEN; then
      die "port $PORT is already in use: $(ss -ltnp "sport = :$PORT" 2>/dev/null | tail -n +2)"
    fi
    here_gb="$(free -g | awk '/^Mem:/ {print $7}')"
    (( here_gb >= MIN_AVAILABLE_GIB )) ||
      warn "only ${here_gb} GiB memory available here: the weights take ~75 GiB a Spark, the caches the rest"
    for rank in 1 2 3; do
      worker_gb="$(worker "$rank" "free -g | awk '/^Mem:/ {print \$7}'" 2>/dev/null || echo 0)"
      (( worker_gb >= MIN_AVAILABLE_GIB )) ||
        warn "only ${worker_gb} GiB memory available on $(worker_host "$rank"): stop other GPU work there"
    done
  fi
  return 0
}

# Build the environment array shared by all ranks.
build_engine_environment() {
  ENGINE_ENV=(
    TF_DS_2D_GU=parity
    "TF_DS_2D_ORDER=$NODE_ORDER"
    "TF_DS_ROUND_ROWS=$ROUND_ROWS"
    "TF_DS_STREAMS=$PARALLEL"
    "TF_DS_SERVED_K=$SERVED_K"
    "TF_DS_WINDOW=$POOL"
    "TF_DS_GRAPHS=$GRAPHS"
    "TF_DS_HC_SIDE=$SIDE"
    "TF_DS_L2_PREFETCH=$PREFETCH"
    "TF_DS_ENGRAM_AIO=$ENGRAM_AIO"
    "TF_DS_ROUND_MS=$ROUND_MS"
    "TF_DS_DRAFT_MS=$DRAFT_MS"
    "HF_HUB_OFFLINE=$HF_HUB_OFFLINE"
  )
  if [[ "$ENGRAM_PACKED" == 1 ]]; then
    ENGINE_ENV+=(
      TF_DS_ENGRAM_PACKED=/engram-packed
      "TF_DS_ENGRAM_OWNED=$ENGRAM_OWNED"
      "TF_DS_ENGRAM_CACHE_MIB=$ENGRAM_CACHE_MIB"
      "TF_DS_ENGRAM_INSTREAM=$ENGRAM_INSTREAM"
    )
  fi
  local variable_name unused
  while IFS='=' read -r variable_name unused; do
    ENGINE_ENV+=("$variable_name=${!variable_name}")
  done < <(env | grep -E '^(TENSORFOLD|TF_DS|TF_SSE)_[A-Z0-9_]+=' |
    grep -vE '^TF_DS_(2D_GU|2D_ORDER|ROUND_ROWS|STREAMS|SERVED_K|WINDOW|GRAPHS|HC_SIDE|L2_PREFETCH|ENGRAM_AIO|ENGRAM_PACKED|ENGRAM_OWNED|ENGRAM_CACHE_MIB|ENGRAM_INSTREAM|ROUND_MS|DRAFT_MS)=' || true)
  ENGINE_ENV+=(
    "TF_DS_PROMPT_DISK_DIR=$PROMPT_DISK_DIR"
    "TF_DS_PROMPT_DISK_GIB=$PROMPT_DISK_GIB"
    "TF_DS_PROMPT_DISK_TAG=$PROMPT_DISK_TAG"
  )
  # Graceful shutdown drain window read by serve.zig (default 2s; keep below STOP_TIMEOUT).
  [[ -z "${TF_SHUTDOWN_DRAIN_SECONDS:-}" ]] || ENGINE_ENV+=("TF_SHUTDOWN_DRAIN_SECONDS=$TF_SHUTDOWN_DRAIN_SECONDS")
}

# Format environment assignments for a remote docker command.
# Args: "$@" — KEY=value entries.
format_env_args() {
  local entry

  for entry in "$@"; do
    printf -- '-e %q ' "$entry"
  done
}

# Build the common follow-rank arguments and engine data paths.
prepare_launch_arguments() {
  DATA="/hf/$DATA_SUB"
  KIT="/hf/$KIT_SUB/kit"
  # Followers receive round settings as flags only (tf-dsv41-lanes does not read TF_DS_GRAPHS & co).
  FOLLOW="--pool $POOL --context $CONTEXT --engram $MODEL_ARG --token-map $DATA/dsv41_token_map.json --drafts $DRAFTS --round-rows $ROUND_ROWS --streams $PARALLEL"
  FOLLOW+=" --graphs $GRAPHS --side $SIDE --prefetch $PREFETCH --aio $ENGRAM_AIO"
}

# Launch one worker rank (3, 2, or 1).
# Args: $1 — rank index (also worker index).
launch_worker_rank() {
  local rank="${1:?rank required}"
  local rank_dir rank_mount rank_file_path remote_command cmd engram_mount

  if (( ! DRY )); then
    worker "$rank" "test -d '$PROMPT_DISK_HOST_DIR' && test -r '$ENGINE_BIN_DIR/native/bin/tensorfold-native' && test -r '$ENGINE_BIN_DIR/bin/tf-dsv41-lanes' && test -r '$ENGINE_BIN_DIR/lib/libtfgrammar.so'" >/dev/null 2>&1 ||
      die "route-a engine or prompt disk directory missing on $(worker_host "$rank")"
  fi
  rank_dir="$DATA/rank-cache"
  rank_mount=""
  rank_file_path=""
  [[ "$RANK_LOCAL" != 1 ]] || rank_file_path="$(rank_file "${ORD[rank]}")"
  if [[ -n "$rank_file_path" ]] &&
    worker "$rank" "[[ \"\$(stat -c '%s %Y' $WORKER_RANK_DIR/${rank_file_path##*/} 2>/dev/null)\" == '$(rank_stamp "$rank_file_path")' ]]" 2>/dev/null; then
    rank_dir="/rank-local"
    rank_mount="-v $WORKER_RANK_DIR:/rank-local:ro"
    LOCAL_RANKS=("$rank" "${LOCAL_RANKS[@]}")
  elif [[ "$RANK_LOCAL" == 1 ]]; then
    warn "rank $rank reads its weight file over NFS: no matching copy in $WORKER_RANK_DIR on $(worker_host "$rank") (PREPARE=1 $(launcher "$FABRIC_EXPECT") restart makes one)"
  fi

  if [[ "$ENGRAM_PACKED" == 1 ]]; then
    cmd="tf-dsv41-lanes $MODEL_ARG $rank_dir $rank 4 ${LINK_HEAD_ADDR[$rank]:-$MASTER_ADDR} $MASTER_PORT $KIT $FOLLOW"
    engram_mount="-v $ENGRAM_PACKED_DIR:/engram-packed:ro"
  else
    cmd="tf-dsv41-lanes $MODEL_ARG $rank_dir $rank 4 ${LINK_HEAD_ADDR[$rank]:-$MASTER_ADDR} $MASTER_PORT $KIT ${FOLLOW/--engram $MODEL_ARG/--engram /engram}"
    engram_mount="-v $WORKER_ENGRAM_DIR:/engram:ro"
  fi
  [[ "$RDMA" == 0 ]] || cmd+=" --rdma ${NODE_HCAS[$rank]}"

  remote_command="mkdir -p $STATE_DIR $LOG_DIR && docker run -d --name $CONTAINER_NAME ${RUN_ARGS[*]} -v $NFS_VOLUME:/hf:ro $engram_mount $rank_mount -v $ENGINE_BIN_DIR:/opt/tensorfold:ro -v $PROMPT_DISK_HOST_DIR:$PROMPT_DISK_DIR:rw $(format_env_args "${ENGINE_ENV[@]}") $(rank_nccl_env "$rank") $IMAGE $cmd"
  if (( DRY )); then
    printf '[dry-run] rank %s on %s:\n  %s\n' "$rank" "$(worker_host "$rank")" "$remote_command"
    return 0
  fi
  log "Rank $rank on $(worker_host "$rank"): $cmd"
  local attempt=0
  until worker "$rank" "$remote_command" >/dev/null 2>&1; do
    attempt=$((attempt + 1))
    if (( attempt >= LAUNCH_ATTEMPTS )); then
      warn "could not start rank $rank on $(worker_host "$rank") after ${attempt} attempt(s)"
      cleanup_started_workers
      die "could not start rank $rank on $(worker_host "$rank")"
    fi
    warn "rank $rank launch failed on $(worker_host "$rank") (attempt ${attempt}/${LAUNCH_ATTEMPTS}); retrying in ${LAUNCH_RETRY_DELAY}s"
    sleep "$LAUNCH_RETRY_DELAY"
  done
  LAUNCHED_WORKER_RANKS+=("$rank")
}

# Build the rank 0 serve command and start it locally.
launch_rank_zero() {
  local listen_addresses serve_name extra_args array_entry
  local -a env_zero=()
  local -a serve_args=()
  local -a rank_zero_command=()
  local -a nccl_arguments=()

  listen_addresses="${LINK_HEAD_ADDR[1]:-$MASTER_ADDR},${LINK_HEAD_ADDR[2]:-$MASTER_ADDR},${LINK_HEAD_ADDR[3]:-$MASTER_ADDR}"
  env_zero=(
    TF_TP_WORLD=4
    "TF_TP_MASTER=$MASTER_ADDR"
    "TF_TP_LISTEN=$listen_addresses"
    "TF_TP_PORT=$MASTER_PORT"
    "TF_DS_RANK_CACHE=$DATA/rank-cache"
    "TF_DS_KIT=$KIT"
    "TENSORFOLD_CUDA_KERNELS=$KIT/aot"
    "TF_DS_ENGRAM=/engram"
    "TF_DS_TOKEN_MAP=$DATA/dsv41_token_map.json"
  )
  serve_args=(
    tensorfold-native serve "$(served_in_container)"
    --backend cuda --host "$HOST" --port "$PORT" --name "$SERVED_NAME"
    --context "$CONTEXT" --parallel "$PARALLEL" --max-tokens "$MAX_TOKENS"
    --temperature "$TEMPERATURE" --top-p "$TOP_P" --top-k "$TOP_K"
  )
  if [[ "$THINKING" == 1 ]]; then
    serve_args+=(--thinking)
  else
    serve_args+=(--no-thinking)
  fi
  [[ -z "$REASONING_EFFORT" ]] || serve_args+=(--reasoning-effort "$REASONING_EFFORT")
  if (( 10#$THINKING_BUDGET > 0 )); then
    serve_args+=(--thinking-budget "$THINKING_BUDGET")
  fi
  serve_args+=(--prompt-cache-gib "$PROMPT_CACHE_GIB")
  [[ "$DRAFTS" == 1 ]] || serve_args+=(--no-drafts)
  serve_args+=(--api-key-file "$API_KEY_FILE" --metrics-open)
  serve_args+=("$@")

  rank_zero_command=(docker run -d --name "$CONTAINER_NAME" "${RUN_ARGS[@]}" -v "$HF_CACHE:/hf:ro")
  rank_zero_command+=(-v "$API_KEY_DIRECTORY:$API_KEY_DIRECTORY:ro")
  rank_zero_command+=(-v "$ENGINE_BIN_DIR:/opt/tensorfold:ro")
  rank_zero_command+=(-v "$PROMPT_DISK_HOST_DIR:$PROMPT_DISK_DIR:rw")
  rank_zero_command+=(-v "$ENGRAM_HOST_DIR:/engram:ro")
  [[ "$ENGRAM_PACKED" != 1 ]] || rank_zero_command+=(-v "$(packed_dir_here):/engram-packed:ro")
  [[ "$RDMA" == 0 ]] || env_zero+=("TF_RDMA_DEVICES=${NODE_HCAS[0]}")
  for array_entry in "${env_zero[@]}" "${ENGINE_ENV[@]}"; do
    rank_zero_command+=(-e "$array_entry")
  done
  read -r -a nccl_arguments <<<"$(rank_nccl_env 0)"
  rank_zero_command+=("${nccl_arguments[@]}" "$IMAGE" "${serve_args[@]}")

  if (( DRY )); then
    printf '[dry-run] rank 0 here:\n  %s\n' "$(printf '%q ' "${rank_zero_command[@]}")"
    exit 0
  fi
  log "Rank 0 here: ${serve_args[*]}"
  if ! "${rank_zero_command[@]}" >/dev/null; then
    warn "rank 0 docker run failed here; cleaning up started worker containers"
    cleanup_started_workers
    docker rm -f "$CONTAINER_NAME" >/dev/null 2>&1 || true
    die "could not start rank 0 here"
  fi
}

# Print step 4 heading based on where worker weight files load from.
print_loading_step() {
  local local_count local_list

  local_count="${#LOCAL_RANKS[@]}"
  local_list="$(IFS=,; echo "${LOCAL_RANKS[*]}")"
  if (( local_count == 3 )); then
    step 4 "Loading: ~75 GiB of weights on each Spark from its own disk, then the caches (a minute or two)"
  elif (( local_count == 1 )); then
    step 4 "Loading: ~75 GiB of weights on each Spark over NFS (rank $local_list from its own disk), then the caches (a few minutes)"
  elif (( local_count == 2 )); then
    step 4 "Loading: ~75 GiB of weights on each Spark over NFS (ranks $local_list from their own disks), then the caches (a few minutes)"
  else
    step 4 "Loading: ~75 GiB of weights on each Spark over NFS, then the caches (a few minutes)"
  fi
}

# Follow rank 0's log (both children must not retain launcher lock fds 7/8).
follow_rank_zero_log() {
docker logs -f "$CONTAINER_NAME" 7>&- 8>&- 2>&1 | sed -u "s/^/  ${D}│${R} /" 7>&- 8>&- &
  LOGS_PID=$!
  trap 'kill "$LOGS_PID" 2>/dev/null || true' EXIT
}

# Report failure, print worker tails, and exit.
# Args: $1 — failure message.
fail_startup() {
  local message="${1:?message required}"
  local rank

  kill "$LOGS_PID" 2>/dev/null || true
  for rank in 1 2 3; do
    printf '%s── rank %s (%s): last log lines ──%s\n' "$D" "$rank" "$(worker_host "$rank")" "$R"
    worker "$rank" docker logs --tail 15 "$CONTAINER_NAME" 2>&1 | sed 's/^/  │ /'
  done
  die "$message"
}

# Poll the API until it answers, failing if a rank exits or WAIT_TIMEOUT expires.
wait_until_ready() {
  local start_time rank

  start_time=$SECONDS
  until api_curl -sf --max-time "$CURL_MAX_TIME_SECONDS" "$URL/v1/models" >/dev/null 2>&1; do
    running_here || fail_startup "rank 0 exited (code $(docker inspect -f '{{.State.ExitCode}}' "$CONTAINER_NAME")) before it was ready"
    for rank in 1 2 3; do
      running_worker "$rank" || fail_startup "rank $rank on $(worker_host "$rank") exited before the server was ready"
    done
    (( SECONDS - start_time < WAIT_TIMEOUT )) || fail_startup "not ready after ${WAIT_TIMEOUT}s (WAIT_TIMEOUT); the ranks are still running"
    sleep "$READY_POLL_SECONDS"
  done
  kill "$LOGS_PID" 2>/dev/null || true
  log "Server answered after $((SECONDS - start_time))s"
}

# Step 5: one smoke completion through all four ranks.
run_smoke_test() {
  local smoke_response

  step 5 "Smoke test: one chat completion through all 4 ranks"
  if smoke_response="$(api_curl -s --max-time "$SMOKE_MAX_TIME_SECONDS" -w '\n%{http_code}' "$URL/v1/chat/completions" -H 'Content-Type: application/json' \
    -d "{\"model\": \"$SERVED_NAME\", \"max_tokens\": $SMOKE_MAX_TOKENS, \"temperature\": 0, \"chat_template_kwargs\": {\"enable_thinking\": false}, \"messages\": [{\"role\": \"user\", \"content\": \"Reply with OK.\"}]}" |
    python3 -c 'import json,sys
def no(why): sys.exit(why)
body, _, code = sys.stdin.read().rpartition("\n")
code == "200" or no("HTTP " + code)
r = json.loads(body)
r.get("error") is None or no("an error reply")
m = r["choices"][0]["message"]
m.get("role", "assistant") == "assistant" or no("not the assistant")
c = (m.get("content") or "").strip()
c or no("no reply text")
len(c) < 8 or len(set(c)) > 2 or no("one repeated character")
print(repr(c[:40]) + ",", r["usage"]["completion_tokens"], "tokens")' 2>/dev/null)"; then
    log "OK: $smoke_response"
  else
    fail_startup "the smoke test request failed (an HTTP error, an error reply, no reply text, or one character repeated); the ranks are still running"
  fi
}

# Print the final live summary.
print_live_summary() {
  local ip_address rank

  if [[ "$HOST" == "0.0.0.0" ]]; then
    ip_address="$(hostname -I 2>/dev/null | tr ' ' '\n' | awk 'NF && !/:/ {print; exit}')"
  elif [[ "$HOST" == "::" ]]; then
    ip_address="$(hostname -I 2>/dev/null | awk '{print $1}')"
  else
    ip_address="$HOST"
  fi
  [[ "$ip_address" != *:* ]] || ip_address="[$ip_address]"
  printf '\n%s  ✔ %s is now LIVE! on port %s%s\n\n' "$G" "$SERVED_NAME" "$PORT" "$R"
  cat <<EOF
    API      http://${ip_address:-<spark-address>}:$PORT/v1   (model: $SERVED_NAME)
    Window   $CONTEXT tokens · $PARALLEL at once · $MODEL_FORMAT · drafts $( [[ "$DRAFTS" == 1 ]] && echo on || echo off) · images $( [[ "$VISION" == 1 ]] && echo on || echo off)
    Prompt   route-a disk $PROMPT_DISK_HOST_DIR -> $PROMPT_DISK_DIR ($PROMPT_DISK_GIB GiB, tag $PROMPT_DISK_TAG)
    Logs     docker logs -f $CONTAINER_NAME$(for rank in 1 2 3; do printf '   (rank %s: ssh %s docker logs -f %s)' "$rank" "$(worker_host "$rank")" "$CONTAINER_NAME"; done)
    Restart  $(launcher "$FABRIC_EXPECT") restart
    Stop     ./stop.sh

EOF
}

# Advisory recovery-readiness gate before a restart/upgrade. FAIL/WARN only warns and never
# blocks startup or triggers an automatic restart (per reliability-recovery-readiness risk).
advisory_readiness_gate() {
  local gate="$SCRIPT_DIR/scripts/recovery-readiness.sh"
  local rc=0 out
  if [[ ! -f "$gate" ]]; then
    warn "recovery-readiness gate missing; skipping advisory pre-start check"
    return 0
  fi
  if (( DRY )); then
    log "DRY_RUN=1: would run advisory recovery-readiness gate before launch"
    return 0
  fi
  # Cold starts / systemd restart run after ExecStop removed containers: allow the gate to
  # degrade container-env to WARN while still checking the other 11 items.
  out="$(READINESS_ALLOW_NO_CONTAINER=1 timeout 60 bash "$gate" 2>&1)" || rc=$?
  if (( rc == 0 )); then
    log "recovery-readiness gate PASS (advisory; start continues)"
  else
    warn "recovery-readiness gate rc=$rc (advisory only; start continues and does not auto-restart): $(printf '%s' "$out" | tail -n 2 | tr '\n' ' ')"
  fi
  return 0
}

# True when the worker's docker daemon answers `docker info`.
# Args: $1 — worker index.
worker_docker_ready() {
  local index="${1:?worker index required}"

  worker "$index" "command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1" 2>/dev/null
}

# Remove containers started on worker ranks by this failed launch attempt.
cleanup_started_workers() {
  local rank

  for rank in "${LAUNCHED_WORKER_RANKS[@]:-}"; do
    [[ -n "$rank" ]] || continue
    if ! worker "$rank" "docker rm -f '$CONTAINER_NAME' >/dev/null 2>&1 || true" >/dev/null 2>&1; then
      warn "cleanup: could not remove $CONTAINER_NAME on rank $rank"
    fi
  done
  LAUNCHED_WORKER_RANKS=()
}

# Wait for every worker's SSH AND docker daemon (a cold boot may start this unit
# before the workers finish booting), then let need_workers report configuration errors.
wait_for_workers() {
  local index deadline

  (( DRY )) && return 0
  deadline=$((SECONDS + WORKER_WAIT_TIMEOUT))
  for index in $(worker_ids); do
    until worker "$index" true 2>/dev/null && worker_docker_ready "$index"; do
      (( SECONDS < deadline )) ||
        die "worker $index ($(worker_host "$index")) not reachable over SSH or docker daemon not ready within ${WORKER_WAIT_TIMEOUT}s"
      sleep 2
    done
  done
}

# Entry point.
main() {
  local rank

  parse_cli "$@"
  [[ "${DRY_RUN:-0}" == 1 ]] && DRY=1
  validate_settings
  check_workers

  init_terminal
  command -v docker >/dev/null || die "docker is not installed"
  mkdir -p "$STATE_DIR" "$LOG_DIR"
  exec 8>"$STATE_DIR/start.lock"
  flock -n 8 || die "another ./start.sh is already running; wait for it to finish"
  acquire_recovery_guard
  if [[ "${START_LOCK_CHECK_ONLY:-0}" == "1" ]]; then
    log "START_LOCK_CHECK_ONLY=1: state/recovery.lock acquired and active_lease checked; exiting fixture probe"
    printf 'PASS: start lock probe ok\n'
    exit 0
  fi
  wait_for_workers
  need_workers
  (( ! DRY )) || log "DRY_RUN=1: printing the docker commands; nothing is stopped, started or prepared"

  API_HOST="$HOST"
  [[ "$HOST" == "0.0.0.0" || "$HOST" == "::" ]] && API_HOST="127.0.0.1"
  [[ "$API_HOST" != *:* ]] || API_HOST="[$API_HOST]"
  URL="http://$API_HOST:$PORT"

  ensure_api_key
  check_already_running
  # Run the advisory gate before check_runtime_environment stops/removes containers,
  # so container-env checks see the live stack instead of always failing.
  advisory_readiness_gate
  prepare_environment
  check_runtime_environment
  build_engine_environment

  step 3 "Launch: container $CONTAINER_NAME, ranks 3 to 1 on the workers, then rank 0 here"
  IFS=, read -r -a ORD <<<"$NODE_ORDER"
  prepare_launch_arguments
  for rank in 3 2 1; do
    launch_worker_rank "$rank"
  done
  launch_rank_zero "${SERVE_EXTRA_ARGS[@]}"

  print_loading_step
  follow_rank_zero_log
  wait_until_ready
  run_smoke_test
  print_live_summary
}

main "$@"
