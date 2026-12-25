# -----------------------------------------------------------------------------
# config.sh — shared settings for start.sh, stop.sh and scripts/*.sh.
#
# Precedence for every setting (highest first):
#   1. the process environment: `PORT=9000 ./start.sh`
#   2. scripts/local.sh (this cluster's values, including WORKER .. WORKER3),
#      then ./.env (KEY=value lines, read only, never executed)
#   3. defaults declared below
#
# Sourced by start.sh, stop.sh, prepare.sh and the operational scripts.
# -----------------------------------------------------------------------------

readonly TP_WORLD_SIZE=4
readonly DEFAULT_MASTER_PORT=29760
readonly DEFAULT_CONTEXT=1048576
readonly DEFAULT_POOL=2097152
readonly DEFAULT_PARALLEL=16
readonly DEFAULT_ROUND_ROWS=48
readonly DEFAULT_MAX_TOKENS=32768
readonly DEFAULT_PORT=8888
readonly DEFAULT_ENGRAM_CACHE_MIB=2048
readonly DEFAULT_LOG_KEEP=10
readonly DEFAULT_TOP_K=20
readonly DEFAULT_DRAFT_MS=25
readonly DEFAULT_PROMPT_CACHE_GIB=2
readonly MIN_PROMPT_CACHE_GIB=0.5
readonly MAX_PROMPT_CACHE_GIB=8
readonly DEFAULT_THINKING_BUDGET=0
readonly MAX_THINKING_BUDGET=1048576

# Print a configuration error and exit.
# Args: $1 — message.
config_error() {
  printf '%s\n' "${1:?message required}" >&2
  exit 1
}

# Validate a 0/1 flag from the environment or local.sh.
# Args: $1 — variable name; $2 — value.
require_binary_flag() {
  local name="${1:?name required}"
  local value="${2:-}"

  [[ "$value" =~ ^[01]$ ]] || config_error "${name} must be 0 or 1"
}

# Validate an integer within an inclusive range.
# Args: $1 — variable name; $2 — value; $3 — minimum; $4 — maximum.
require_int_range() {
  local name="${1:?name required}"
  local value="${2:-}"
  local minimum="${3:?minimum required}"
  local maximum="${4:?maximum required}"
  local normalized

  [[ "$value" =~ ^[0-9]+$ ]] || config_error "${name} must be an integer, not '${value}'"
  normalized="${value#"${value%%[!0]*}"}"
  [[ -n "$normalized" ]] || normalized=0
  # Reject values whose canonical digits exceed 12 before any arithmetic so 2^64 and
  # larger values cannot wrap modulo 2^64 through bash's integer expression evaluator.
  (( ${#normalized} <= 12 )) ||
    config_error "${name} must be between $minimum and $maximum, not $value"
  awk -v value="$normalized" -v minimum="$minimum" -v maximum="$maximum" \
    'BEGIN { exit !(value + 0 >= minimum + 0 && value + 0 <= maximum + 0) }' ||
    config_error "${name} must be between $minimum and $maximum, not $value"
}

# Validate a decimal GiB budget within a range in 0.5 GiB steps (engine accepts finite f64 GiB).
# Args: $1 — variable name; $2 — value; $3 — minimum; $4 — maximum.
require_gib_range() {
  local name="${1:?name required}"
  local value="${2:-}"
  local minimum="${3:?minimum required}"
  local maximum="${4:?maximum required}"

  [[ "$value" =~ ^[0-9]+([.][0-9]+)?$ ]] ||
    config_error "${name} must be a GiB number (${minimum}..${maximum}), not '${value}'"
  awk -v value="$value" -v minimum="$minimum" -v maximum="$maximum" \
    'BEGIN { v = value + 0; exit !(v >= minimum + 0 && v <= maximum + 0) }' ||
    config_error "${name} must be between $minimum and $maximum GiB, not $value"
  awk -v value="$value" 'BEGIN { v = value + 0; exit !((v * 2) == int(v * 2 + 0.5)) }' ||
    config_error "${name} must use 0.5 GiB steps, not $value"
}

# Resolve the repository root from this sourced file's location.
# Sets global _cfg_root.
resolve_config_root() {
  _cfg_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)"
}

# Load scripts/local.sh while preserving values that came from the environment.
# Args: $1 — path to local.sh.
load_local_settings() {
  local local_file="${1:?path required}"
  local key
  local -a environment_keys=()
  local -A environment_values=()

  [[ -f "$local_file" ]] || return 0
  while IFS= read -r key; do
    environment_keys+=("$key")
    environment_values["$key"]="${!key}"
  done < <(compgen -e)

  # shellcheck disable=SC1090
  source "$local_file"

  for key in "${environment_keys[@]}"; do
    [[ "${!key-}" == "${environment_values[$key]}" ]] || export "$key=${environment_values[$key]}"
  done
}

# Load simple KEY=value settings from ./.env when the variable is not already set.
# Args: $1 — path to .env.
load_dotenv_file() {
  local dotenv_file="${1:?path required}"
  local line key value

  [[ -f "$dotenv_file" ]] || return 0
  while IFS= read -r line || [[ -n "$line" ]]; do
    [[ "$line" =~ ^[[:space:]]*(export[[:space:]]+)?([A-Za-z_][A-Za-z0-9_]*)=(.*)$ ]] || continue
    key="${BASH_REMATCH[2]}"
    value="${BASH_REMATCH[3]}"
    if [[ "$value" =~ ^\"([^\"]*)\"[[:space:]]*(#.*)?$ || "$value" =~ ^\'([^\']*)\'[[:space:]]*(#.*)?$ ]]; then
      value="${BASH_REMATCH[1]}"
    else
      value="${value%%#*}"
      value="${value%"${value##*[![:space:]]}"}"
    fi
    [[ -n "${!key+set}" ]] || export "$key=$value"
  done < "$dotenv_file"
}

resolve_config_root
load_local_settings "${_cfg_root}/scripts/local.sh"
load_dotenv_file "${_cfg_root}/.env"
unset -f resolve_config_root load_local_settings load_dotenv_file

# ---------------------------------------------------------------- the four Sparks
# This machine serves NCCL rank 0 and the API; WORKER, WORKER2, WORKER3 (ssh targets,
# key-based) are NCCL ranks 1-3. On a ring list the workers in ring order.
TP=$TP_WORLD_SIZE
WORKER="${WORKER:-}"
FABRIC_PEER="${FABRIC_PEER:-}"
WORKER_HF_CACHE="${WORKER_HF_CACHE:-}"
WORKER2="${WORKER2:-}"
FABRIC_PEER2="${FABRIC_PEER2:-}"
WORKER_HF_CACHE2="${WORKER_HF_CACHE2:-}"
WORKER3="${WORKER3:-}"
FABRIC_PEER3="${FABRIC_PEER3:-}"
WORKER_HF_CACHE3="${WORKER_HF_CACHE3:-}"
MASTER_PORT="${MASTER_PORT:-$DEFAULT_MASTER_PORT}"   # keep the rendezvous port on private links

# Rendezvous address: this node's address reachable by every worker. Prefer a non-loopback,
# non-Tailscale IPv4 address when available; MASTER_ADDR overrides the derivation.
_ts='^100[.](6[4-9]|[7-9][0-9]|1[01][0-9]|12[0-7])[.]'
_ma=$(getent ahostsv4 "$(hostname)" 2>/dev/null | awk -v t="$_ts" '$1 !~ /^127\./ && $1 !~ t {print $1; exit}' || true)
[[ -n "$_ma" ]] || _ma=$(hostname -I 2>/dev/null | tr ' ' '\n' | awk -v t="$_ts" 'NF && $1 !~ /:/ && $1 !~ t {print $1; exit}' || true)
[[ -n "$_ma" ]] || _ma=$(hostname -I 2>/dev/null | awk '{print $1}' || true)
MASTER_ADDR="${MASTER_ADDR:-$_ma}"
unset _ts _ma

SOCKET_IFNAME="${SOCKET_IFNAME:-}"
# 2D split node served by each NCCL rank (TF_DS_2D_ORDER): auto selects 0,1,3,2 on a ring
# (row/column partners on direct cables) and 0,1,2,3 on a switch.
ORDER="${ORDER:-auto}"

# ---------------------------------------------------------------- checkpoint / engine / kit
# DERISKED=1 selects Blackfrost-AI's checkpoint. NVFP4=1 selects NVIDIA's NVFP4 release.
# Explicit MODEL_ID / MODEL_REVISION still win.
DERISKED="${DERISKED:-0}"
require_binary_flag DERISKED "$DERISKED"
NVFP4="${NVFP4:-0}"
require_binary_flag NVFP4 "$NVFP4"
[[ "$NVFP4" != 1 || "$DERISKED" != 1 ]] || config_error "NVFP4=1 and DERISKED=1 name two checkpoints: set one"

_default_model="deepseek-ai/DeepSeek-V4.1-Flash-1017"
[[ "$DERISKED" != 1 ]] || _default_model="Blackfrost-AI/DeepSeek-V4.1-Flash-1017-DERISKED-FP8"
[[ "$NVFP4" != 1 ]] || _default_model="nvidia/DeepSeek-V4.1-Flash-1017-NVFP4"
MODEL_ID="${MODEL_ID:-$_default_model}"

_default_revision=""
case "$MODEL_ID" in
  deepseek-ai/DeepSeek-V4.1-Flash-1017) _default_revision="1bae0e1088993b9b82de08f59de5be5a34e42170" ;;
  Blackfrost-AI/DeepSeek-V4.1-Flash-1017-DERISKED-FP8) _default_revision="4bb7df57c6bf26caf40e8da905e4062aed088ea6" ;;
  nvidia/DeepSeek-V4.1-Flash-1017-NVFP4) _default_revision="480550d349ede47a048eb65a276c5c01a06256e2" ;;
esac
unset _default_model
MODEL_REVISION="${MODEL_REVISION-$_default_revision}"
unset _default_revision

# Banner text for the selected checkpoint.
if [[ "$MODEL_ID" == "nvidia/DeepSeek-V4.1-Flash-1017-NVFP4" ]]; then
  MODEL_FORMAT="NVFP4 experts / MXFP4 Engram"
  MODEL_SIZE="~430 GB"
else
  MODEL_FORMAT="native FP8 / MXFP4"
  MODEL_SIZE="~510 GB"
fi

# ABLIT=1 grafts the Keys native-FP8 sidecar (attn.wo_b, layers 10-35) onto the checkpoint
# before rank caches are baked. Gated model: accept terms and provide HF_TOKEN when used.
ABLIT="${ABLIT:-0}"
require_binary_flag ABLIT "$ABLIT"
ABLIT_ID="drowzeys/keys-DeepSeek-V4.1-Flash-1017-Abliterated"
ABLIT_REVISION="${ABLIT_REVISION:-de412d2249632903dace23399526e00a145aada5}"
ABLIT_SIDECAR="wo_b_l10_35_1017.safetensors"

# TensorFold fork and kernel kit pins.
TF_REPO="${TF_REPO:-https://github.com/bertholomus/TensorFold.git}"
TF_REF="${TF_REF:-59402086381a42c74d53053443224eec2790b4c5}"
KIT_REPO="${KIT_REPO:-https://github.com/bertholomus/deepseek-v4.1-tensorfold-tp4-4xgb10.git}"
KIT_REF="${KIT_REF:-6033ea48a27004b2715db82190e2a61f33411d92}"
ZIG_VERSION="${ZIG_VERSION:-0.17.0}"
ZIG_SHA256="${ZIG_SHA256:-9e8d11661d4ae3bd57702a3832781e23ad151dde5798e16a5ccd503f65234ff8}"
XGRAMMAR_TAG="${XGRAMMAR_TAG:-v0.2.8}"
XGRAMMAR_REF="${XGRAMMAR_REF:-97787376faee5ed8466cfad57c99855e4ce2f6aa}"
PYAV_VERSION="${PYAV_VERSION:-18.1.0}"
BASE_IMAGE="${BASE_IMAGE:-nvcr.io/nvidia/pytorch:26.07-py3}"

# OFFLINE_BUILD=1 builds from zig/Dockerfile.offline and zig/vendor without network access.
OFFLINE_BUILD="${OFFLINE_BUILD:-0}"
require_binary_flag OFFLINE_BUILD "$OFFLINE_BUILD"

# Hash the inputs that define the engine image; the short hash becomes the image tag.
image_hash() {
  (
    cd "$_cfg_root" || exit 1
    cat zig/patches/*.patch 2>/dev/null
    cat zig/Dockerfile
    [[ "$OFFLINE_BUILD" != 1 ]] || cat zig/Dockerfile.offline
    echo "$TF_REPO $TF_REF zig-$ZIG_VERSION $ZIG_SHA256 $BASE_IMAGE xg-$XGRAMMAR_REF pyav-$PYAV_VERSION offline=$OFFLINE_BUILD"
  ) | sha256sum | cut -c1-12
}

IMAGE="${IMAGE:-tensorfold-dsv41:native-$(image_hash)}"
CONTAINER_NAME="${CONTAINER_NAME:-dsv41-flash-tf}"   # the same name on every Spark

# ---------------------------------------------------------------- serving
SERVED_NAME="${SERVED_NAME:-DeepSeek-V4.1-Flash-1017}"
HOST="${HOST:-0.0.0.0}"
PORT="${PORT:-$DEFAULT_PORT}"

# Per-request positions (prompt and reply) and the shared pool across streams.
CONTEXT="${CONTEXT:-$DEFAULT_CONTEXT}"
POOL="${POOL:-$DEFAULT_POOL}"
PARALLEL="${PARALLEL:-$DEFAULT_PARALLEL}"
ROUND_ROWS="${ROUND_ROWS:-$DEFAULT_ROUND_ROWS}"
MAX_TOKENS="${MAX_TOKENS:-$DEFAULT_MAX_TOKENS}"
THINKING="${THINKING:-1}"

# Default reasoning effort when a request omits reasoning_effort.
REASONING_EFFORT="${REASONING_EFFORT:-max}"

# Unified-memory budget for kept prompt states (GiB). The engine defaults to 0.5 GiB
# when --prompt-cache-gib is omitted; 2 GiB avoids continuous eviction at ~79 states.
PROMPT_CACHE_GIB="${PROMPT_CACHE_GIB:-$DEFAULT_PROMPT_CACHE_GIB}"
require_gib_range PROMPT_CACHE_GIB "$PROMPT_CACHE_GIB" "$MIN_PROMPT_CACHE_GIB" "$MAX_PROMPT_CACHE_GIB"

# Server-side reasoning token cap. 0 keeps the engine default (no cap); only a
# positive value is passed as --thinking-budget, and request-level budgets still win.
THINKING_BUDGET="${THINKING_BUDGET:-$DEFAULT_THINKING_BUDGET}"
require_int_range THINKING_BUDGET "$THINKING_BUDGET" 0 "$MAX_THINKING_BUDGET"
# Canonical decimal form: no leading zeros, so start.sh arithmetic and --thinking-budget agree.
THINKING_BUDGET="${THINKING_BUDGET#"${THINKING_BUDGET%%[!0]*}"}"
THINKING_BUDGET="${THINKING_BUDGET:-0}"

# Default sampling parameters (model card recommendation: temperature 1.0, top_p 1.0, top_k 20).
TEMPERATURE="${TEMPERATURE:-1.0}"
TOP_P="${TOP_P:-1.0}"
TOP_K="${TOP_K:-$DEFAULT_TOP_K}"

DRAFTS="${DRAFTS:-1}"   # checkpoint's DSpark draft blocks (exact; only speed changes)
VISION="${VISION:-1}"   # images in user turns and tool results

# Engine settings matching the served configuration.
RDMA="${RDMA:-1}"
GRAPHS="${GRAPHS:-1}"
SIDE="${SIDE:-1}"
PREFETCH="${PREFETCH:-1}"
ENGRAM_AIO="${ENGRAM_AIO:-1}"

# Engram packed-shard options (zig/patches/0003; off by default).
ENGRAM_PACKED="${ENGRAM_PACKED:-0}"
[[ "$MODEL_ID" != "nvidia/DeepSeek-V4.1-Flash-1017-NVFP4" || "$ENGRAM_PACKED" != 1 ]] ||
  config_error "ENGRAM_PACKED=1 reads FP8 Engram tables: NVFP4=1's are MXFP4; leave it 0"
ENGRAM_OWNED="${ENGRAM_OWNED:-1}"
ENGRAM_CACHE_MIB="${ENGRAM_CACHE_MIB:-$DEFAULT_ENGRAM_CACHE_MIB}"
ENGRAM_INSTREAM="${ENGRAM_INSTREAM:-0}"

# Measured decode-round cost by row count (1 .. ROUND_ROWS), used by the lane core's
# draft-budget model (TF_DS_ROUND_MS): 21.5 ms for 1 stream x 1 row up to 179.1 ms for 48.
ROUND_MS="${ROUND_MS:-21.5,26.3,31.1,36.0,40.3,44.7,49.0,53.4,57.1,60.8,64.5,68.2,72.0,75.7,79.4,83.1,86.4,89.7,93.0,96.3,99.6,102.9,106.2,109.5,112.8,116.1,119.4,122.7,126.0,129.3,132.6,135.9,138.6,141.3,144.0,146.7,149.4,152.1,154.8,157.5,160.2,162.9,165.6,168.3,171.0,173.7,176.4,179.1}"
DRAFT_MS="${DRAFT_MS:-$DEFAULT_DRAFT_MS}"

# Draft verification policy (TF_DS_SERVED_K): solo = served lane's own choice when one
# stream is live; all = that choice for any stream count; off = lane core allocation only.
SERVED_K="${SERVED_K:-solo}"

# ---------------------------------------------------------------- files
HF_CACHE="${HF_CACHE:-${HF_HOME:-$HOME/.cache/huggingface}}"
# Per-revision data directory shared by rank cache, token map and served model view.
DATA_SUB="tensorfold-dsv41/${MODEL_REVISION:0:8}"
[[ "$ABLIT" != 1 ]] || DATA_SUB+="-ablit-${ABLIT_REVISION:0:8}"
DATA_DIR="$HF_CACHE/$DATA_SUB"
KIT_SUB="tensorfold-dsv41/kit-${KIT_REF:0:8}"

# Optional NFS export of this Spark's HF_CACHE to the workers.
NFS_PATH="${NFS_PATH:-/huggingface}"
NFS_SERVER="${NFS_SERVER:-}"
NFS_SERVER2="${NFS_SERVER2:-}"
NFS_SERVER3="${NFS_SERVER3:-}"
NFS_VOLUME="${NFS_VOLUME:-dsv41-hf}"

# Engram tables (checkpoint shards 47 and 48) on each worker's own disk.
WORKER_ENGRAM_DIR="${WORKER_ENGRAM_DIR:-\$HOME/.cache/dsv41-tensorfold/engram-${MODEL_REVISION:0:8}}"
# RANK_LOCAL=1 copies each worker's own weight file to its own disk too.
RANK_LOCAL="${RANK_LOCAL:-0}"
WORKER_RANK_DIR="${WORKER_RANK_DIR:-\$HOME/.cache/dsv41-tensorfold/rank-cache-${DATA_SUB//\//-}}"

# Print this Spark's weight file of 2D node $1 (name carries the index hash); empty if absent.
rank_file() {
  local node="${1:?node required}"
  local candidate

  for candidate in "$DATA_DIR"/rank-cache/rank"$node"of4-*.bin; do
    [[ -f "$candidate" ]] && {
      printf '%s\n' "$candidate"
      return 0
    }
  done
  return 0
}

# Identify a weight file's bytes across Sparks: size and modification time.
# Args: $1 — weight file path.
rank_stamp() {
  local file="${1:?file required}"

  stat -c '%s %Y' "$file"
}

# With ENGRAM_PACKED=1, packed shards replace per-worker Engram copies on each Spark's disk.
ENGRAM_PACKED_DIR="${ENGRAM_PACKED_DIR:-\$HOME/.cache/dsv41-tensorfold/engram-packed-${MODEL_REVISION:0:8}}"

# Resolve $HOME in a configured path for this node.
# Args: $1 — path that may contain the literal sequence $HOME.
expand_home_path() {
  local path="${1:?path required}"

  printf '%s\n' "${path//\$HOME/$HOME}"
}

# Resolve the local packed-shard directory.
packed_dir_here() {
  expand_home_path "$ENGRAM_PACKED_DIR"
}

# Number of packed-shard partitions: 4 when each node owns its quarter, else 1.
packed_nodes() {
  if [[ "$ENGRAM_OWNED" == 1 ]]; then
    printf '4\n'
  else
    printf '1\n'
  fi
}

# List the checkpoint's Engram shard filenames in sorted order.
engram_shards() {
  local index_file
  index_file="$(model_cache_dir)/snapshots/$(snapshot_rev)/model.safetensors.index.json"

  python3 -c '
import json
import sys

weight_map = json.load(open(sys.argv[1], encoding="utf-8"))["weight_map"]
print(" ".join(sorted({name for key, name in weight_map.items() if ".engram." in key})))
' "$index_file"
}

STATE_DIR="${STATE_DIR:-$HOME/.local/state/dsv41-tensorfold}"
LOG_DIR="${LOG_DIR:-$HOME/.cache/dsv41-tensorfold/logs}"
LOG_KEEP="${LOG_KEEP:-$DEFAULT_LOG_KEEP}"
HF_HUB_OFFLINE="${HF_HUB_OFFLINE:-1}"

# ---------------------------------------------------------------- output helpers
# Emit an ANSI colour code only when the target stream is a terminal.
# Args: $1 — file descriptor (1 stdout, 2 stderr); $2 — SGR parameters.
terminal_color() {
  local descriptor="${1:?descriptor required}"
  local sequence="${2:?sequence required}"

  [[ -t "$descriptor" ]] && printf '\033[%sm' "$sequence" || true
}

log() {
  printf '%s[%s]%s %s\n' "$(terminal_color 1 '1;36')" "$(basename "$0")" "$(terminal_color 1 0)" "$*"
}

warn() {
  printf '%s[%s] WARN:%s %s\n' "$(terminal_color 2 '1;33')" "$(basename "$0")" "$(terminal_color 2 0)" "$*" >&2
}

die() {
  printf '%s[%s] ERROR:%s %s\n' "$(terminal_color 2 '1;31')" "$(basename "$0")" "$(terminal_color 2 0)" "$*" >&2
  exit 1
}

[[ -z "${HF_TOKEN:-}" ]] || export HF_TOKEN

# Hugging Face cache directory for MODEL_ID.
model_cache_dir() {
  printf '%s\n' "$HF_CACHE/hub/models--${MODEL_ID//\//--}"
}

# Snapshot revision this setup serves: explicit pin, else refs/main.
snapshot_rev() {
  local revision="$MODEL_REVISION"

  [[ -n "$revision" ]] || revision="$(cat "$(model_cache_dir)/refs/main" 2>/dev/null || true)"
  printf '%s\n' "$revision"
}

# Checkpoint path as containers see it (HF_CACHE is mounted at /hf on every Spark).
model_in_container() {
  if [[ "$ABLIT" == 1 ]]; then
    printf '%s\n' "/hf/$DATA_SUB/checkpoint"
  else
    printf '%s\n' "/hf/hub/models--${MODEL_ID//\//--}/snapshots/$(snapshot_rev)"
  fi
}

# Served model view prepared by prepare.sh (checkpoint links plus recipe chat template).
served_in_container() {
  printf '%s\n' "/hf/$DATA_SUB/model"
}

# Marker recording what prepare.sh last left ready; start.sh re-runs prepare when it changes.
PREPARED_MARKER="$STATE_DIR/prepared"

# Describe the prepared state as a single shell-quoted line (C locale).
prepared_state() {
  local index template_hash field
  local -a fields=()

  template_hash="$(sha256sum "$_cfg_root/model/chat_template.jinja" | cut -c1-64)" &&
    [[ -n "$template_hash" ]] ||
    die "cannot hash model/chat_template.jinja (sha256sum)"

  fields=(
    "model=$MODEL_ID@$(snapshot_rev)"
    "image=$(image_ident "$IMAGE")"
    "kit=$KIT_REF"
    "order=$ORDER"
    "engram=$WORKER_ENGRAM_DIR"
    "ablit=$ABLIT"
  )
  [[ "$ENGRAM_PACKED" != 1 ]] || fields+=("packed=$ENGRAM_PACKED_DIR/$(packed_nodes)")
  [[ "$RANK_LOCAL" != 1 ]] || fields+=("rank_local=$WORKER_RANK_DIR")
  fields+=(
    "hf=$HF_CACHE"
    "nfs_path=$NFS_PATH"
    "nfs_volume=$NFS_VOLUME"
    "template=$template_hash"
  )
  for index in 1 2 3; do
    fields+=("w$index=$(worker_host "$index")" "nfs$index=$(wval NFS_SERVER "$index")")
  done
  (export LC_ALL=C; printf '%q ' "${fields[@]}"; echo)
}

# Atomically record prepared_state so a failure leaves the previous marker intact.
write_prepared_marker() {
  local state

  state="$(prepared_state)" || return 1
  printf '%s\n' "$state" > "$PREPARED_MARKER.new" &&
    mv -f "$PREPARED_MARKER.new" "$PREPARED_MARKER"
}
