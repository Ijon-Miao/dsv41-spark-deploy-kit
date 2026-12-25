#!/usr/bin/env bash
# -----------------------------------------------------------------------------
# dsv41-prompt-cache-history.sh — route-a prompt cache ROI 历史采集器
#
# 只读采集 /metrics、kvcache 快照汇总（find .tfsnap -printf '%s %T@'）、
# docker logs 中 prompt cache: / prompt disk: restoring/failed 行、
# /proc 的 MemAvailable/Swap/PSI/load，按行追加到
#   ${CACHE_HISTORY_DIR:-/root/route-a-1214/state/cache-history}/YYYYMMDD.jsonl
# 单行 < 1KB，保留 KEEP_DAYS=30 天。绝不记录 prompt 文本、API key、客户端身份。
#
# 安全性：服务侧只读调用（curl GET、docker logs、find 只读），仅写自身遥测目录。
# 遥测追加写失败时按追加前字节数 truncate 回滚；【无需服务回滚】。
# 运行模式：
#   --once       采集一次并追加 JSONL（systemd timer 使用；默认）
#   --check      采集并校验，不写任何文件（只读；用于部署前验证）
#   --self-test  在 mktemp 临时目录内创建 fixture 自测（不触碰真实状态）
#   --fixture DIR 使用目录内 metrics.txt/docker-logs.txt/tfsnap.txt/meminfo/
#                 pressure-memory/loadavg 作为离线输入（测试用）
#
# 输出 PASS / WARN / FAIL，对应退出码 0 / 1 / 2。
# 环境覆盖：
#   CACHE_HISTORY_DIR, METRICS_URL, CONTAINER_NAME, KVCACHE_DIR, PROMPT_DISK_GIB,
#   KEEP_DAYS, HTTP_TIMEOUT, LOG_LOOKBACK_SECONDS, DOCKER_BIN, PROC_DIR,
#   KVCACHE_WARN_PCT, KVCACHE_FAIL_PCT
# -----------------------------------------------------------------------------
set -euo pipefail
umask 027

readonly SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
readonly SELF_PATH="${SCRIPT_DIR}/$(basename -- "${BASH_SOURCE[0]}")"

readonly DEFAULT_CACHE_HISTORY_DIR="/root/route-a-1214/state/cache-history"
readonly DEFAULT_METRICS_URL="http://127.0.0.1:8888/metrics"
readonly DEFAULT_CONTAINER_NAME="dsv41-route-a-tf"
readonly DEFAULT_KVCACHE_DIR="/root/route-a-1214/kvcache"
readonly DEFAULT_PROC_DIR="/proc"
readonly DEFAULT_DOCKER_BIN="docker"
readonly DEFAULT_PROMPT_DISK_GIB="200"
readonly DEFAULT_KEEP_DAYS="30"
readonly DEFAULT_HTTP_TIMEOUT="5"
readonly DEFAULT_LOG_LOOKBACK_SECONDS="21600"
readonly DEFAULT_KVCACHE_WARN_PCT="70"
readonly DEFAULT_KVCACHE_FAIL_PCT="85"
readonly DEFAULT_FIND_MAXDEPTH="3"
readonly MAX_LINE_BYTES="1024"
readonly BYTES_PER_GIB="1073741824"

CACHE_HISTORY_DIR="${CACHE_HISTORY_DIR:-$DEFAULT_CACHE_HISTORY_DIR}"
METRICS_URL="${METRICS_URL:-$DEFAULT_METRICS_URL}"
CONTAINER_NAME="${CONTAINER_NAME:-$DEFAULT_CONTAINER_NAME}"
KVCACHE_DIR="${KVCACHE_DIR:-$DEFAULT_KVCACHE_DIR}"
PROC_DIR="${PROC_DIR:-$DEFAULT_PROC_DIR}"
DOCKER_BIN="${DOCKER_BIN:-$DEFAULT_DOCKER_BIN}"
PROMPT_DISK_GIB="${PROMPT_DISK_GIB:-$DEFAULT_PROMPT_DISK_GIB}"
KEEP_DAYS="${KEEP_DAYS:-$DEFAULT_KEEP_DAYS}"
HTTP_TIMEOUT="${HTTP_TIMEOUT:-$DEFAULT_HTTP_TIMEOUT}"
LOG_LOOKBACK_SECONDS="${LOG_LOOKBACK_SECONDS:-$DEFAULT_LOG_LOOKBACK_SECONDS}"
KVCACHE_WARN_PCT="${KVCACHE_WARN_PCT:-$DEFAULT_KVCACHE_WARN_PCT}"
KVCACHE_FAIL_PCT="${KVCACHE_FAIL_PCT:-$DEFAULT_KVCACHE_FAIL_PCT}"
FIXTURE_DIR="${FIXTURE_DIR:-}"

MODE="once"
DO_PRUNE=1
TMP_DIR=""
STATUS="PASS"
EXIT_CODE=0
FAIL_FLAG=0
declare -a WARN_CODES=()
declare -A M=()
declare -A LOG=()
declare -A PREV_CACHE=()

usage() {
  awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0"
}

die_usage() {
  printf 'FAIL usage: %s\n' "${1:-invalid arguments}" >&2
  exit 2
}

parse_args() {
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --once)
        MODE="once"
        shift
        ;;
      --check)
        MODE="check"
        DO_PRUNE=0
        shift
        ;;
      --self-test)
        MODE="self-test"
        shift
        ;;
      --fixture)
        [[ $# -ge 2 && -n "$2" ]] || die_usage "--fixture needs a directory"
        FIXTURE_DIR="$2"
        shift 2
        ;;
      --prune)
        DO_PRUNE=1
        shift
        ;;
      --no-prune)
        DO_PRUNE=0
        shift
        ;;
      -h|--help)
        usage
        exit 0
        ;;
      *)
        die_usage "unknown option: $1"
        ;;
    esac
  done
}

cleanup() {
  if [[ -n "$TMP_DIR" && -d "$TMP_DIR" ]]; then
    rm -rf -- "$TMP_DIR"
  fi
}

add_warn() {
  local code="${1:?warn code required}"
  local existing
  [[ "$code" =~ ^[a-z0-9_]+$ ]] || die_usage "bad warn code"
  for existing in "${WARN_CODES[@]}"; do
    [[ "$existing" == "$code" ]] && return 0
  done
  WARN_CODES+=("$code")
}

mark_fail() {
  FAIL_FLAG=1
}

finalize_status() {
  if (( FAIL_FLAG == 1 )); then
    STATUS="FAIL"
    EXIT_CODE=2
  elif (( ${#WARN_CODES[@]} > 0 )); then
    STATUS="WARN"
    EXIT_CODE=1
  else
    STATUS="PASS"
    EXIT_CODE=0
  fi
}

is_number() {
  [[ "${1:-}" =~ ^[0-9]+(\.[0-9]+)?$ ]]
}

need_number() {
  local name="${1:?name required}"
  local value="${2:-}"
  if ! is_number "$value"; then
    printf 'FAIL invalid numeric field %s=%s\n' "$name" "$value" >&2
    return 1
  fi
}

require_cmd() {
  command -v "$1" >/dev/null 2>&1
}

find_python() {
  local candidate
  for candidate in python3 python; do
    if command -v "$candidate" >/dev/null 2>&1 && "$candidate" -c 'import sys' >/dev/null 2>&1; then
      printf '%s\n' "$candidate"
      return 0
    fi
  done
  return 1
}

metric_source_description() {
  if [[ -n "$FIXTURE_DIR" ]]; then
    printf 'fixture:%s/metrics.txt' "$FIXTURE_DIR"
  else
    printf '%s' "$METRICS_URL"
  fi
}

fetch_metrics() {
  local out="$TMP_DIR/metrics.txt"
  if [[ -n "$FIXTURE_DIR" ]]; then
    [[ -r "$FIXTURE_DIR/metrics.txt" ]] || return 1
    cat -- "$FIXTURE_DIR/metrics.txt" > "$out"
    return 0
  fi
  curl -fsS --max-time "$HTTP_TIMEOUT" "$METRICS_URL" > "$out"
}

# 解析 Prometheus 文本；requests_total 按状态聚合，绝不保存 key 标签。
parse_metrics() {
  local src="$TMP_DIR/metrics.txt"
  local out="$TMP_DIR/metrics.env"
  awk '
    function clean(x) {
      return (x ~ /^[0-9]+(\.[0-9]+)?$/) ? x : "NA"
    }
    /^tensorfold:requests_total\{/ {
      value = clean($NF)
      if (value == "NA") next
      if ($0 ~ /key="unauthenticated"/) {
        unauth += value
        if ($0 ~ /status="2[0-9][0-9]"/) unauth_ok += value
        else if ($0 ~ /status="4[0-9][0-9]"/) unauth_4xx += value
        next
      }
      if ($0 ~ /status="2[0-9][0-9]"/) ok += value
      else if ($0 ~ /status="4[0-9][0-9]"/) c4 += value
      else if ($0 ~ /status="5[0-9][0-9]"/) c5 += value
      next
    }
    $1=="tensorfold:requests_running" { running=clean($2) }
    $1=="tensorfold:requests_waiting" { waiting=clean($2) }
    $1=="tensorfold:prompt_tokens_total" { prompt_total=clean($2) }
    $1=="tensorfold:prompt_tokens_cached_total" { prompt_cached=clean($2) }
    $1=="tensorfold:generation_tokens_total" { gen_total=clean($2) }
    $1=="tensorfold:request_latency_seconds_count" { lat_n=clean($2) }
    $1=="tensorfold:request_latency_seconds_sum" { lat_s=clean($2) }
    $1=="tensorfold:request_prefill_seconds_count" { pre_n=clean($2) }
    $1=="tensorfold:request_prefill_seconds_sum" { pre_s=clean($2) }
    $1=="tensorfold:request_decode_seconds_count" { dec_n=clean($2) }
    $1=="tensorfold:request_decode_seconds_sum" { dec_s=clean($2) }
    $1=="tensorfold:time_to_first_token_seconds_count" { ttft_n=clean($2) }
    $1=="tensorfold:time_to_first_token_seconds_sum" { ttft_s=clean($2) }
    END {
      printf "running=%s\n", (running==""?"NA":running)
      printf "waiting=%s\n", (waiting==""?"NA":waiting)
      printf "prompt_total=%s\n", (prompt_total==""?"NA":prompt_total)
      printf "prompt_cached=%s\n", (prompt_cached==""?"NA":prompt_cached)
      printf "gen_total=%s\n", (gen_total==""?"NA":gen_total)
      printf "lat_n=%s\n", (lat_n==""?"NA":lat_n)
      printf "lat_s=%s\n", (lat_s==""?"NA":lat_s)
      printf "pre_n=%s\n", (pre_n==""?"NA":pre_n)
      printf "pre_s=%s\n", (pre_s==""?"NA":pre_s)
      printf "dec_n=%s\n", (dec_n==""?"NA":dec_n)
      printf "dec_s=%s\n", (dec_s==""?"NA":dec_s)
      printf "ttft_n=%s\n", (ttft_n==""?"NA":ttft_n)
      printf "ttft_s=%s\n", (ttft_s==""?"NA":ttft_s)
      printf "ok=%d\n", ok
      printf "c4=%d\n", c4
      printf "c5=%d\n", c5
      printf "unauth=%d\n", unauth
      printf "unauth_ok=%d\n", unauth_ok
      printf "unauth_4xx=%d\n", unauth_4xx
    }
  ' "$src" > "$out"

  local line key value
  M=()
  while IFS='=' read -r key value; do
    [[ -n "$key" ]] || continue
    M["$key"]="$value"
  done < "$out"

  local required=(
    running waiting prompt_total prompt_cached gen_total
    lat_n lat_s pre_n pre_s dec_n dec_s ttft_n ttft_s
  )
  for key in "${required[@]}"; do
    value="${M[$key]:-NA}"
    if ! is_number "$value"; then
      printf 'FAIL required metric missing/invalid: %s=%s\n' "$key" "$value" >&2
      return 1
    fi
  done
}

collect_kvcache() {
  local raw="$TMP_DIR/tfsnap.txt"
  if [[ -n "$FIXTURE_DIR" ]]; then
    if [[ -r "$FIXTURE_DIR/tfsnap.txt" ]]; then
      cat -- "$FIXTURE_DIR/tfsnap.txt" > "$raw"
    else
      : > "$raw"
    fi
  else
    if [[ ! -d "$KVCACHE_DIR" ]]; then
      add_warn "kv_dir_missing"
      : > "$raw"
    elif ! find "$KVCACHE_DIR" -maxdepth "$DEFAULT_FIND_MAXDEPTH" -type f -name '*.tfsnap' -printf '%s %T@\n' > "$raw" 2>/dev/null; then
      add_warn "kv_read_failed"
      : > "$raw"
    fi
  fi

  local parsed="$TMP_DIR/kv.env"
  awk '
    NF >= 2 && $1 ~ /^[0-9]+$/ && $2 ~ /^[0-9]+(\.[0-9]+)?$/ {
      count++
      bytes += $1
      if (newest == "" || $2 + 0 > newest + 0) newest = $2
      if (oldest == "" || $2 + 0 < oldest + 0) oldest = $2
    }
    END {
      printf "kv_count=%d\n", count
      printf "kv_bytes=%.0f\n", bytes
      printf "kv_newest=%s\n", (newest == "" ? "0" : newest)
      printf "kv_oldest=%s\n", (oldest == "" ? "0" : oldest)
    }
  ' "$raw" > "$parsed"

  local line key value
  while IFS='=' read -r key value; do
    [[ -n "$key" ]] || continue
    M["$key"]="$value"
  done < "$parsed"

  local pct
  pct="$(awk -v b="${M[kv_bytes]}" -v g="$PROMPT_DISK_GIB" -v gib="$BYTES_PER_GIB" \
    'BEGIN { total = (g + 0) * gib; if (total <= 0) { printf "0.00"; exit } printf "%.2f", (b + 0) * 100.0 / total }')"
  M["kv_pct"]="$pct"

  if awk -v p="$pct" -v t="$KVCACHE_FAIL_PCT" 'BEGIN { exit !(p + 0 >= t + 0) }'; then
    mark_fail
  elif awk -v p="$pct" -v t="$KVCACHE_WARN_PCT" 'BEGIN { exit !(p + 0 >= t + 0) }'; then
    add_warn "kv_usage_high"
  fi
}

collect_host() {
  local meminfo pressure loadavg
  if [[ -n "$FIXTURE_DIR" ]]; then
    meminfo="$FIXTURE_DIR/meminfo"
    pressure="$FIXTURE_DIR/pressure-memory"
    loadavg="$FIXTURE_DIR/loadavg"
  else
    meminfo="$PROC_DIR/meminfo"
    pressure="$PROC_DIR/pressure/memory"
    loadavg="$PROC_DIR/loadavg"
  fi

  local mem_avail_kb=0 swap_total_kb=0 swap_free_kb=0
  if [[ -r "$meminfo" ]]; then
    mem_avail_kb="$(awk '/^MemAvailable:/ { print $2; exit }' "$meminfo" 2>/dev/null || true)"
    swap_total_kb="$(awk '/^SwapTotal:/ { print $2; exit }' "$meminfo" 2>/dev/null || true)"
    swap_free_kb="$(awk '/^SwapFree:/ { print $2; exit }' "$meminfo" 2>/dev/null || true)"
  else
    add_warn "host_partial"
  fi
  [[ "$mem_avail_kb" =~ ^[0-9]+$ ]] || { mem_avail_kb=0; add_warn "host_partial"; }
  [[ "$swap_total_kb" =~ ^[0-9]+$ ]] || { swap_total_kb=0; add_warn "host_partial"; }
  [[ "$swap_free_kb" =~ ^[0-9]+$ ]] || { swap_free_kb=0; add_warn "host_partial"; }

  local memory_mib swap_used_mib
  memory_mib="$(awk -v k="$mem_avail_kb" 'BEGIN { printf "%.1f", k / 1024.0 }')"
  swap_used_mib="$(awk -v t="$swap_total_kb" -v f="$swap_free_kb" 'BEGIN { d = t - f; if (d < 0) d = 0; printf "%.1f", d / 1024.0 }')"

  local psi_some="0.00" psi_full="0.00"
  if [[ -r "$pressure" ]]; then
    psi_some="$(awk '/^some / { for (i=1; i<=NF; i++) if ($i ~ /^avg10=/) { sub(/^avg10=/, "", $i); print $i; exit } }' "$pressure" 2>/dev/null || true)"
    psi_full="$(awk '/^full / { for (i=1; i<=NF; i++) if ($i ~ /^avg10=/) { sub(/^avg10=/, "", $i); print $i; exit } }' "$pressure" 2>/dev/null || true)"
  else
    add_warn "host_partial"
  fi
  is_number "$psi_some" || psi_some="0.00"
  is_number "$psi_full" || psi_full="0.00"

  local load1="0.00"
  if [[ -r "$loadavg" ]]; then
    load1="$(awk '{ print $1; exit }' "$loadavg" 2>/dev/null || true)"
  fi
  is_number "$load1" || load1="0.00"

  M["mem_avail_mib"]="$memory_mib"
  M["swap_used_mib"]="$swap_used_mib"
  M["psi_some10"]="$psi_some"
  M["psi_full10"]="$psi_full"
  M["load1"]="$load1"
}

extract_json_number() {
  local line="${1:-}" key="${2:?key required}"
  local re=".*\"${key}\":([0-9]+).*"
  if [[ "$line" =~ $re ]]; then
    printf '%s\n' "${BASH_REMATCH[1]}"
  fi
}

extract_json_string() {
  local line="${1:-}" key="${2:?key required}"
  local re=".*\"${key}\":\"([^\"]*)\".*"
  if [[ "$line" =~ $re ]]; then
    printf '%s\n' "${BASH_REMATCH[1]}"
  fi
}

read_previous_state() {
  PREV_LC=""
  PREV_CACHE=()
  local files=()
  shopt -s nullglob
  files=("$CACHE_HISTORY_DIR"/[0-9][0-9][0-9][0-9][0-9][0-9][0-9][0-9].jsonl)
  shopt -u nullglob
  (( ${#files[@]} > 0 )) || return 0
  local latest="${files[${#files[@]}-1]}"
  local line
  line="$(tail -n 1 -- "$latest" 2>/dev/null || true)"
  [[ -n "$line" ]] || return 0
  PREV_LC="$(extract_json_string "$line" lc || true)"
  if [[ "$line" == *'"known":1'* ]]; then
    local key
    for key in states held_mib spare_mib budget_mib hits misses evicted refused failed recalled recall_failed; do
      PREV_CACHE["$key"]="$(extract_json_number "$line" "$key" || true)"
    done
  fi
}

collect_logs() {
  local parsed="$TMP_DIR/log.env"
  local logs_ok=1
  local since_arg=""

  # 日志流直接管道进 awk，只在内存中解析；不把原始 docker logs 落盘。
  run_log_awk() {
    awk -v cursor="$PREV_LC" '
    function norm_ts(t,  n, frac) {
      if (t !~ /Z$/) return t
      t = substr(t, 1, length(t) - 1)
      n = index(t, ".")
      if (n == 0) return t ".000000000Z"
      frac = substr(t, n + 1)
      while (length(frac) < 9) frac = frac "0"
      return substr(t, 1, n - 1) "." substr(frac, 1, 9) "Z"
    }
    function parse_summary(msg,  s, n, i, arr, mib_idx) {
      s = msg
      sub(/^.*prompt cache: /, "", s)
      if (index(s, "; ") > 0) s = substr(s, index(s, "; ") + 2)
      gsub(/[(),]/, " ", s)
      n = split(s, arr, " ")
      mib_idx = 0
      for (i = 1; i <= n; i++) {
        if (arr[i] == "states" && i > 1) sum_states = arr[i - 1] + 0
        else if (arr[i] == "MiB" && i > 1) {
          mib_idx++
          if (mib_idx == 1) sum_held = arr[i - 1] + 0
          else if (mib_idx == 2) sum_spare = arr[i - 1] + 0
          else if (mib_idx == 3) sum_budget = arr[i - 1] + 0
        }
        else if (arr[i] == "hits" && i < n) sum_hits = arr[i + 1] + 0
        else if (arr[i] == "misses" && i < n) sum_misses = arr[i + 1] + 0
        else if (arr[i] == "evicted" && i < n) sum_evicted = arr[i + 1] + 0
        else if (arr[i] == "refused" && i < n) sum_refused = arr[i + 1] + 0
        else if (arr[i] == "failed" && i < n) sum_failed = arr[i + 1] + 0
        else if (arr[i] == "recalled" && i < n) sum_recalled = arr[i + 1] + 0
        else if (arr[i] == "recall_failed" && i < n) sum_recall_failed = arr[i + 1] + 0
      }
      summary_found = 1
    }
    function parse_restore(msg,  s, n, i, arr) {
      s = msg
      gsub(/[(),]/, " ", s)
      n = split(s, arr, " ")
      for (i = 1; i < n; i++) {
        if (arr[i] == "restoring" && arr[i + 1] ~ /^[0-9]+$/) {
          restoring_n++
          restoring_tok += arr[i + 1] + 0
          return
        }
      }
    }
    {
      maxall = (maxall > cursor ? maxall : cursor)
      ts = ""
      msg = $0
      if ($1 ~ /^[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T/) {
        ts = norm_ts($1)
        sub(/^[^ ]+ /, "", msg)
        if (cursor != "" && ts <= cursor) next
        if (ts > maxall) maxall = ts
      }
      low = tolower(msg)
      if (low ~ /prompt cache:/) {
        if (msg ~ /[0-9]+ states, [0-9]+ MiB and [0-9]+ MiB spare of [0-9]+ MiB \(hits /) {
          parse_summary(msg)
        } else if (low ~ /(failed|corrupt|unusable|error|fatal|dropped)/) {
          failed_n++
        }
      } else if (low ~ /prompt disk:/) {
        if (low ~ /restoring [0-9]+ tokens/) {
          parse_restore(msg)
        } else if (low ~ /(failed|corrupt|unusable|error|fatal|dropped)/) {
          failed_n++
        }
      }
    }
    END {
      printf "restoring_n=%d\n", restoring_n
      printf "restoring_tok=%.0f\n", restoring_tok
      printf "failed_n=%d\n", failed_n
      printf "summary_found=%d\n", summary_found
      printf "states=%d\n", (sum_states + 0)
      printf "held_mib=%d\n", (sum_held + 0)
      printf "spare_mib=%d\n", (sum_spare + 0)
      printf "budget_mib=%d\n", (sum_budget + 0)
      printf "hits=%d\n", (sum_hits + 0)
      printf "misses=%d\n", (sum_misses + 0)
      printf "evicted=%d\n", (sum_evicted + 0)
      printf "refused=%d\n", (sum_refused + 0)
      printf "cache_failed=%d\n", (sum_failed + 0)
      printf "recalled=%d\n", (sum_recalled + 0)
      printf "recall_failed=%d\n", (sum_recall_failed + 0)
      printf "max_ts=%s\n", (maxall == "" ? "" : maxall)
    }
  ' "$@"
  }

  if [[ -n "$FIXTURE_DIR" ]]; then
    if [[ -r "$FIXTURE_DIR/docker-logs.txt" ]]; then
      run_log_awk "$FIXTURE_DIR/docker-logs.txt" > "$parsed"
    else
      run_log_awk < /dev/null > "$parsed"
      add_warn "logs_unavailable"
      logs_ok=0
    fi
  else
    if [[ -n "$PREV_LC" ]]; then
      since_arg="$PREV_LC"
    else
      since_arg="$(( $(date +%s) - LOG_LOOKBACK_SECONDS ))"
    fi
    local -a docker_cmd=("$DOCKER_BIN" logs --timestamps --since "$since_arg" "$CONTAINER_NAME")
    if command -v timeout >/dev/null 2>&1; then
      docker_cmd=(timeout 15 "${docker_cmd[@]}")
    fi
    # Engine info/prompt-cache summaries are written to container stderr, which `docker logs` forwards to its own
    # stderr: merge both streams so the parser sees cache summaries as well as stdout diagnostics.
    if ! "${docker_cmd[@]}" 2>&1 | run_log_awk > "$parsed"; then
      add_warn "logs_unavailable"
      logs_ok=0
      run_log_awk < /dev/null > "$parsed"
    fi
  fi

  local line key value
  LOG=()
  while IFS='=' read -r key value; do
    [[ -n "$key" ]] || continue
    LOG["$key"]="$value"
  done < "$parsed"

  # 若本轮窗口没有新的 cache 汇总行，沿用上一条 JSONL 中的缓存状态。
  if [[ "${LOG[summary_found]:-0}" != "1" ]]; then
    if [[ -n "${PREV_CACHE[states]:-}" ]]; then
      LOG["summary_found"]="1"
      LOG["states"]="${PREV_CACHE[states]}"
      LOG["held_mib"]="${PREV_CACHE[held_mib]}"
      LOG["spare_mib"]="${PREV_CACHE[spare_mib]}"
      LOG["budget_mib"]="${PREV_CACHE[budget_mib]}"
      LOG["hits"]="${PREV_CACHE[hits]}"
      LOG["misses"]="${PREV_CACHE[misses]}"
      LOG["evicted"]="${PREV_CACHE[evicted]}"
      LOG["refused"]="${PREV_CACHE[refused]}"
      LOG["cache_failed"]="${PREV_CACHE[failed]}"
      LOG["recalled"]="${PREV_CACHE[recalled]}"
      LOG["recall_failed"]="${PREV_CACHE[recall_failed]}"
    elif (( logs_ok == 1 )); then
      add_warn "no_cache_summary"
    fi
  fi

  if [[ "${LOG[failed_n]:-0}" =~ ^[0-9]+$ ]] && (( LOG[failed_n] > 0 )); then
    add_warn "disk_failed_events"
  fi

  local max_ts="${LOG[max_ts]:-}"
  if [[ -n "$max_ts" && "$max_ts" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.]+Z$ ]]; then
    LOG_CURSOR="$max_ts"
  else
    LOG_CURSOR="$PREV_LC"
    [[ "$LOG_CURSOR" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.]+Z$ ]] || LOG_CURSOR=""
  fi
}

build_json_line() {
  local ts epoch
  ts="$(date --iso-8601=seconds)"
  epoch="$(date +%s)"
  [[ "$ts" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.+-]+$ ]] || {
    printf 'FAIL invalid timestamp: %s\n' "$ts" >&2
    return 1
  }

  local known=0
  if [[ "${LOG[summary_found]:-0}" == "1" ]]; then
    known=1
  fi

  local k
  for k in running waiting prompt_total prompt_cached gen_total lat_n lat_s pre_n pre_s dec_n dec_s ttft_n ttft_s \
    ok c4 c5 unauth kv_count kv_bytes kv_newest kv_oldest mem_avail_mib swap_used_mib psi_some10 psi_full10 load1; do
    need_number "$k" "${M[$k]:-NA}" || return 1
  done
  for k in states held_mib spare_mib budget_mib hits misses evicted refused cache_failed recalled recall_failed; do
    need_number "cache_${k}" "${LOG[$k]:-0}" || return 1
  done
  for k in restoring_n restoring_tok failed_n; do
    need_number "log_${k}" "${LOG[$k]:-0}" || return 1
  done
  [[ "$LOG_CURSOR" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.]+Z$ || -z "$LOG_CURSOR" ]] || LOG_CURSOR=""

  local warn_json=""
  local code
  for code in "${WARN_CODES[@]}"; do
    warn_json+="${warn_json:+,}\"${code}\""
  done

  LINE="$(printf '{"ts":"%s","epoch":%s,"req":{"done":%s,"ok":%s,"c4":%s,"c5":%s,"unauth":%s,"running":%s,"waiting":%s},"tok":{"prompt":%s,"cached":%s,"gen":%s},"hist":{"lat_n":%s,"lat_s":%s,"pre_n":%s,"pre_s":%s,"dec_n":%s,"dec_s":%s,"ttft_n":%s,"ttft_s":%s},"cache":{"known":%s,"states":%s,"held_mib":%s,"spare_mib":%s,"budget_mib":%s,"hits":%s,"misses":%s,"evicted":%s,"refused":%s,"failed":%s,"recalled":%s,"recall_failed":%s},"disk":{"restoring_n":%s,"restoring_tok":%s,"failed_n":%s},"kv":{"count":%s,"bytes":%s,"newest":%s,"oldest":%s},"host":{"mem_avail_mib":%s,"swap_used_mib":%s,"psi_some10":%s,"psi_full10":%s,"load1":%s},"lc":"%s","status":"%s","warn":[%s]}' \
    "$ts" "$epoch" \
    "${M[lat_n]}" "${M[ok]}" "${M[c4]}" "${M[c5]}" "${M[unauth]}" "${M[running]}" "${M[waiting]}" \
    "${M[prompt_total]}" "${M[prompt_cached]}" "${M[gen_total]}" \
    "${M[lat_n]}" "${M[lat_s]}" "${M[pre_n]}" "${M[pre_s]}" "${M[dec_n]}" "${M[dec_s]}" "${M[ttft_n]}" "${M[ttft_s]}" \
    "$known" "${LOG[states]:-0}" "${LOG[held_mib]:-0}" "${LOG[spare_mib]:-0}" "${LOG[budget_mib]:-0}" \
    "${LOG[hits]:-0}" "${LOG[misses]:-0}" "${LOG[evicted]:-0}" "${LOG[refused]:-0}" "${LOG[cache_failed]:-0}" \
    "${LOG[recalled]:-0}" "${LOG[recall_failed]:-0}" \
    "${LOG[restoring_n]:-0}" "${LOG[restoring_tok]:-0}" "${LOG[failed_n]:-0}" \
    "${M[kv_count]}" "${M[kv_bytes]}" "${M[kv_newest]}" "${M[kv_oldest]}" \
    "${M[mem_avail_mib]}" "${M[swap_used_mib]}" "${M[psi_some10]}" "${M[psi_full10]}" "${M[load1]}" \
    "$LOG_CURSOR" "$STATUS" "$warn_json")"

  if (( ${#LINE} >= MAX_LINE_BYTES )); then
    printf 'FAIL JSONL line too long: %d bytes (max %d)\n' "${#LINE}" "$MAX_LINE_BYTES" >&2
    return 1
  fi
  if [[ "$LINE" == *$'\n'* ]]; then
    printf 'FAIL JSONL line contains newline\n' >&2
    return 1
  fi
}

append_line_safely() {
  local target="${1:?target required}"
  local line="${2:?line required}"
  local prev_size=0
  mkdir -p -- "$CACHE_HISTORY_DIR"
  chmod 0750 -- "$CACHE_HISTORY_DIR" 2>/dev/null || true
  if [[ -f "$target" ]]; then
    prev_size="$(wc -c < "$target" | tr -d ' ')"
  fi
  if ! printf '%s\n' "$line" >> "$target"; then
    if [[ -f "$target" ]]; then
      truncate -s "$prev_size" -- "$target" 2>/dev/null || true
    fi
    return 1
  fi
}

prune_old_files() {
  local dir="${1:?dir required}"
  local keep_days="${2:-$KEEP_DAYS}"
  [[ "$keep_days" =~ ^[0-9]+$ ]] || return 0
  (( keep_days > 0 )) || return 0
  local file base
  while IFS= read -r -d '' file; do
    base="$(basename -- "$file")"
    [[ "$base" =~ ^[0-9]{8}\.jsonl$ ]] || continue
    rm -f -- "$file" || true
  done < <(find "$dir" -maxdepth 1 -type f -name '[0-9][0-9][0-9][0-9][0-9][0-9][0-9][0-9].jsonl' -mtime +"$((keep_days - 1))" -print0 2>/dev/null)
}

acquire_lock() {
  mkdir -p -- "$CACHE_HISTORY_DIR"
  chmod 0750 -- "$CACHE_HISTORY_DIR" 2>/dev/null || true
  if command -v flock >/dev/null 2>&1; then
    exec 9>"$CACHE_HISTORY_DIR/.sampler.lock"
    if ! flock -n 9; then
      printf 'WARN cache-history sampler busy (lock held); skip this cycle\n'
      exit 1
    fi
  fi
}

print_summary() {
  local mode="${1:?mode required}"
  local hit_ratio="n/a"
  if is_number "${M[prompt_total]}" && awk -v p="${M[prompt_total]}" 'BEGIN { exit !(p + 0 > 0) }'; then
    hit_ratio="$(awk -v c="${M[prompt_cached]}" -v p="${M[prompt_total]}" 'BEGIN { printf "%.2f%%", (c + 0) * 100.0 / (p + 0) }')"
  fi
  local kv_gib
  kv_gib="$(awk -v b="${M[kv_bytes]:-0}" 'BEGIN { printf "%.2f", (b + 0) / 1073741824.0 }')"
  printf '%s cache-history [%s]: hit=%s prompt=%s cached=%s kv=%s files/%.2fGiB (%.2f%% of %sGiB) cache_states=%s held=%s/%sMiB evicted=%s restoring=%s/%s failed=%s warn=[%s]\n' \
    "$STATUS" "$mode" "$hit_ratio" "${M[prompt_total]:-?}" "${M[prompt_cached]:-?}" "${M[kv_count]:-0}" "$kv_gib" "${M[kv_pct]:-0.00}" "$PROMPT_DISK_GIB" \
    "${LOG[states]:-0}" "${LOG[held_mib]:-0}" "${LOG[budget_mib]:-0}" "${LOG[evicted]:-0}" \
    "${LOG[restoring_n]:-0}" "${LOG[restoring_tok]:-0}" "${LOG[failed_n]:-0}" "${WARN_CODES[*]}"
}

run_once_or_check() {
  local mode="${1:?mode required}"
  TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/dsv41-cache-history.XXXXXX")"

  read_previous_state
  if ! fetch_metrics; then
    printf 'FAIL cache-history [%s]: cannot read metrics from %s\n' "$mode" "$(metric_source_description)"
    return 2
  fi
  if ! parse_metrics; then
    printf 'FAIL cache-history [%s]: metrics parse failed (%s)\n' "$mode" "$(metric_source_description)"
    return 2
  fi

  collect_kvcache
  collect_host
  collect_logs

  finalize_status
  if ! build_json_line; then
    printf 'FAIL cache-history [%s]: could not build valid JSONL row\n' "$mode"
    return 2
  fi

  if [[ "$mode" == "check" ]]; then
    print_summary "check/no-write"
    return "$EXIT_CODE"
  fi

  local day target
  day="$(date +%Y%m%d)"
  target="$CACHE_HISTORY_DIR/${day}.jsonl"
  if ! append_line_safely "$target" "$LINE"; then
    printf 'FAIL cache-history [once]: append failed for %s\n' "$target"
    return 2
  fi
  if (( DO_PRUNE == 1 )); then
    prune_old_files "$CACHE_HISTORY_DIR" "$KEEP_DAYS"
  fi
  print_summary "append"
  return "$EXIT_CODE"
}

write_fixture() {
  local dir="${1:?dir required}"
  mkdir -p -- "$dir"
  printf '%s\n' \
    'tensorfold:requests_total{key="file-1",status="200"} 100' \
    'tensorfold:requests_total{key="file-1",status="400"} 2' \
    'tensorfold:requests_total{key="file-1",status="500"} 0' \
    'tensorfold:requests_total{key="unauthenticated",status="200"} 300' \
    'tensorfold:requests_total{key="unauthenticated",status="401"} 1' \
    'tensorfold:requests_running 0' \
    'tensorfold:requests_waiting 0' \
    'tensorfold:prompt_tokens_total 1000000' \
    'tensorfold:prompt_tokens_cached_total 900000' \
    'tensorfold:generation_tokens_total 5000' \
    'tensorfold:request_latency_seconds_count 20' \
    'tensorfold:request_latency_seconds_sum 100.5' \
    'tensorfold:request_prefill_seconds_count 20' \
    'tensorfold:request_prefill_seconds_sum 40.0' \
    'tensorfold:request_decode_seconds_count 20' \
    'tensorfold:request_decode_seconds_sum 50.5' \
    'tensorfold:time_to_first_token_seconds_count 20' \
    'tensorfold:time_to_first_token_seconds_sum 60.25' > "$dir/metrics.txt"
  printf '%s\n' \
    '2026-12-24T12:00:00.000000000Z info: prompt disk: restoring 6144 tokens asynchronously into slot 0' \
    '2026-12-24T12:00:02.000000000Z info: prompt cache: 1000 tokens, resumed at 900, kept 100; 79 states, 503 MiB and 0 MiB spare of 512 MiB (hits 281, misses 164, evicted 100, refused 0, failed 4, recalled 3, recall_failed 0)' > "$dir/docker-logs.txt"
  printf '%s\n' \
    '1048576 1798115000.5' \
    '2097152 1798116000.25' > "$dir/tfsnap.txt"
  printf '%s\n' \
    'MemTotal:       130000000 kB' \
    'MemAvailable:    30000000 kB' \
    'SwapTotal:        8000000 kB' \
    'SwapFree:         2800000 kB' > "$dir/meminfo"
  printf '%s\n' \
    'some avg10=0.15 avg60=0.10 avg300=0.05 total=123456' \
    'full avg10=0.05 avg60=0.02 avg300=0.01 total=65432' > "$dir/pressure-memory"
  printf '%s\n' '1.25 1.10 0.95 1/500 12345' > "$dir/loadavg"
}

self_test() {
  local py
  py="$(find_python || true)"
  [[ -n "$py" ]] || { printf 'FAIL self-test: python3/python required for JSON validation\n'; return 2; }
  local tmp
  tmp="$(mktemp -d "${TMPDIR:-/tmp}/dsv41-cache-history-test.XXXXXX")"
  local fix="$tmp/fixture"
  local state="$tmp/state"
  write_fixture "$fix"

  export CACHE_HISTORY_DIR="$state"
  export PROMPT_DISK_GIB="200"
  export KVCACHE_DIR="$tmp/unused-kvcache"

  local out rc
  set +e
  out="$("${BASH:-bash}" "$SELF_PATH" --once --fixture "$fix" --no-prune 2>&1)"
  rc=$?
  set -e
  if [[ $rc -ne 0 || "$out" != PASS* ]]; then
    printf 'FAIL self-test: clean fixture once expected PASS/0, got rc=%s out=%s\n' "$rc" "$out"
    rm -rf -- "$tmp"
    return 2
  fi

  local day file
  day="$(date +%Y%m%d)"
  file="$state/${day}.jsonl"
  [[ -f "$file" ]] || { printf 'FAIL self-test: JSONL not created\n'; rm -rf -- "$tmp"; return 2; }
  [[ "$(wc -l < "$file" | tr -d ' ')" == "1" ]] || { printf 'FAIL self-test: expected 1 line\n'; rm -rf -- "$tmp"; return 2; }

  local line
  line="$(head -n 1 -- "$file")"
  if (( ${#line} >= MAX_LINE_BYTES )); then
    printf 'FAIL self-test: line length %d >= %d\n' "${#line}" "$MAX_LINE_BYTES"
    rm -rf -- "$tmp"
    return 2
  fi
  "$py" - "$file" <<'PYTEST' || { printf 'FAIL self-test: JSON validation failed\n'; rm -rf -- "$tmp"; return 2; }
import json
import sys

with open(sys.argv[1], "r", encoding="utf-8") as fh:
    row = json.loads(fh.readline())
assert row["cache"]["known"] == 1, row
assert row["cache"]["states"] == 79, row
assert row["cache"]["held_mib"] == 503, row
assert row["cache"]["budget_mib"] == 512, row
assert row["cache"]["evicted"] == 100, row
assert row["disk"]["restoring_n"] == 1, row
assert row["disk"]["restoring_tok"] == 6144, row
assert row["disk"]["failed_n"] == 0, row
assert row["kv"]["count"] == 2, row
assert row["kv"]["bytes"] == 3145728, row
assert row["tok"]["prompt"] == 1000000, row
assert row["tok"]["cached"] == 900000, row
assert row["req"]["done"] == 20, row
assert row["status"] == "PASS", row
raw = json.dumps(row)
for forbidden in ("api-key", "Bearer", "sk-"):
    assert forbidden not in raw, forbidden
PYTEST

  # 第二次：cursor 过滤旧日志，不应再次累计 restoring；且沿用 cache 汇总。
  set +e
  out="$("${BASH:-bash}" "$SELF_PATH" --once --fixture "$fix" --no-prune 2>&1)"
  rc=$?
  set -e
  if [[ $rc -ne 0 || "$out" != PASS* ]]; then
    printf 'FAIL self-test: second once expected PASS/0, got rc=%s out=%s\n' "$rc" "$out"
    rm -rf -- "$tmp"
    return 2
  fi
  line="$(tail -n 1 -- "$file")"
  "$py" - "$line" <<'PYTEST2' || { printf 'FAIL self-test: cursor/second-row assertion failed\n'; rm -rf -- "$tmp"; return 2; }
import json
import sys

row = json.loads(sys.argv[1])
assert row["disk"]["restoring_n"] == 0, row
assert row["disk"]["restoring_tok"] == 0, row
assert row["cache"]["known"] == 1, row
assert row["cache"]["states"] == 79, row
PYTEST2

  # 新失败行 -> WARN / exit 1，--check 不写文件。
  printf '%s\n' \
    '2026-12-24T12:00:03.000000000Z warning: dsv41 prompt disk: saving 1000 tokens failed locally (canceled true)' >> "$fix/docker-logs.txt"
  local before_lines
  before_lines="$(wc -l < "$file" | tr -d ' ')"
  set +e
  out="$("${BASH:-bash}" "$SELF_PATH" --check --fixture "$fix" 2>&1)"
  rc=$?
  set -e
  if [[ $rc -ne 1 || "$out" != WARN* ]]; then
    printf 'FAIL self-test: failed-event check expected WARN/1, got rc=%s out=%s\n' "$rc" "$out"
    rm -rf -- "$tmp"
    return 2
  fi
  [[ "$(wc -l < "$file" | tr -d ' ')" == "$before_lines" ]] || { printf 'FAIL self-test: --check wrote JSONL\n'; rm -rf -- "$tmp"; return 2; }

  # 损坏 metrics -> FAIL / exit 2。
  local bad="$tmp/bad-fixture"
  write_fixture "$bad"
  : > "$bad/metrics.txt"
  set +e
  out="$("${BASH:-bash}" "$SELF_PATH" --check --fixture "$bad" 2>&1)"
  rc=$?
  set -e
  if [[ $rc -ne 2 || "$out" != FAIL* ]]; then
    printf 'FAIL self-test: empty metrics expected FAIL/2, got rc=%s out=%s\n' "$rc" "$out"
    rm -rf -- "$tmp"
    return 2
  fi

  # kvcache 阈值：占配额 90% -> FAIL / exit 2。
  local high="$tmp/high-fixture"
  write_fixture "$high"
  printf '%s\n' "200000000000 1798116000.25" > "$high/tfsnap.txt"
  set +e
  out="$("${BASH:-bash}" "$SELF_PATH" --check --fixture "$high" 2>&1)"
  rc=$?
  set -e
  if [[ $rc -ne 2 || "$out" != FAIL* ]]; then
    printf 'FAIL self-test: high kvcache expected FAIL/2, got rc=%s out=%s\n' "$rc" "$out"
    rm -rf -- "$tmp"
    return 2
  fi

  rm -rf -- "$tmp"
  printf 'PASS self-test: fixture collect, cursor dedup, warn/fail thresholds and read-only check verified\n'
  return 0
}

main() {
  parse_args "$@"
  trap cleanup EXIT

  if [[ "$MODE" == "self-test" ]]; then
    self_test
    exit $?
  fi

  if [[ -z "$FIXTURE_DIR" && "$MODE" == "once" ]]; then
    acquire_lock
  fi

  if [[ -n "$FIXTURE_DIR" && ! -d "$FIXTURE_DIR" ]]; then
    printf 'FAIL cache-history: fixture directory not found: %s\n' "$FIXTURE_DIR"
    exit 2
  fi

  run_once_or_check "$MODE"
  exit $?
}

main "$@"
