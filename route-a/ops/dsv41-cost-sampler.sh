#!/usr/bin/env bash
# -----------------------------------------------------------------------------
# dsv41-cost-sampler.sh — route-a 单位算力成本 60s 只读采样器
#
# 每行追加一条 JSONL 到
#   ${COST_TELEMETRY_DIR:-/root/route-a-1214/state/cost-telemetry}/YYYYMMDD.jsonl
# 保留 KEEP_DAYS=90 天，单行 < 1KB，日增 < 1MB。字段：
#   - 时间戳（ISO + epoch）
#   - /metrics: requests_total 聚合、prompt/cached/generation tokens、
#     latency/prefill/decode/ttft 的 count+sum、requests_running/waiting
#   - nvidia-smi: GPU rail power.draw (W) 与 utilization.gpu (%)，仅 GPU rail
#     （GB10 power limit N/A，无 SoC/整机/PSU 传感器；采样仅 rank0 本地 GPU）
#   - MemAvailable / Swap used / PSI memory some10+full10 / load1
#   - kvcache .tfsnap 文件数与字节
# 绝不记录 prompt 文本、API key 或客户端身份。
#
# 安全性：服务侧只读（GET /metrics、nvidia-smi 查询、find 只读），仅写自身遥测目录。
# 追加写失败时 truncate 回滚到写入前字节数；写失败不影响 dsv41-route-a 服务。
# 【无需服务回滚】。
#
# 运行模式：
#   --once       采集一次并追加（systemd timer 使用；默认）
#   --check      采集/解析校验，不写文件（只读）
#   --self-test  在 mktemp 临时目录内用 fixture 自测
#   --fixture DIR 使用 DIR 下 metrics.txt/gpu.txt/tfsnap.txt/meminfo/
#                 pressure-memory/loadavg 作为离线输入
#
# 输出 PASS / WARN / FAIL，对应退出码 0 / 1 / 2。
# 环境覆盖：
#   COST_TELEMETRY_DIR, METRICS_URL, KVCACHE_DIR, GPU_QUERY_FILE, PROC_DIR,
#   KEEP_DAYS, HTTP_TIMEOUT, NVIDIA_SMI_BIN
# -----------------------------------------------------------------------------
set -euo pipefail
umask 027

readonly SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
readonly SELF_PATH="${SCRIPT_DIR}/$(basename -- "${BASH_SOURCE[0]}")"

readonly DEFAULT_COST_TELEMETRY_DIR="/root/route-a-1214/state/cost-telemetry"
readonly DEFAULT_METRICS_URL="http://127.0.0.1:8888/metrics"
readonly DEFAULT_KVCACHE_DIR="/root/route-a-1214/kvcache"
readonly DEFAULT_PROC_DIR="/proc"
readonly DEFAULT_NVIDIA_SMI_BIN="nvidia-smi"
readonly DEFAULT_KEEP_DAYS="90"
readonly DEFAULT_HTTP_TIMEOUT="5"
readonly DEFAULT_FIND_MAXDEPTH="3"
readonly MAX_LINE_BYTES="1024"
readonly SECONDS_PER_DAY="86400"

COST_TELEMETRY_DIR="${COST_TELEMETRY_DIR:-$DEFAULT_COST_TELEMETRY_DIR}"
METRICS_URL="${METRICS_URL:-$DEFAULT_METRICS_URL}"
KVCACHE_DIR="${KVCACHE_DIR:-$DEFAULT_KVCACHE_DIR}"
PROC_DIR="${PROC_DIR:-$DEFAULT_PROC_DIR}"
NVIDIA_SMI_BIN="${NVIDIA_SMI_BIN:-$DEFAULT_NVIDIA_SMI_BIN}"
GPU_QUERY_FILE="${GPU_QUERY_FILE:-}"
KEEP_DAYS="${KEEP_DAYS:-$DEFAULT_KEEP_DAYS}"
HTTP_TIMEOUT="${HTTP_TIMEOUT:-$DEFAULT_HTTP_TIMEOUT}"
FIXTURE_DIR="${FIXTURE_DIR:-}"

MODE="once"
DO_PRUNE=1
TMP_DIR=""
STATUS="PASS"
EXIT_CODE=0
FAIL_FLAG=0
declare -a WARN_CODES=()
declare -A M=()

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

# 与 dsv41-prompt-cache-history.sh 同口径：requests_total 只按状态聚合，不留 key 标签。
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

collect_gpu() {
  local raw="$TMP_DIR/gpu.csv"
  local ok=1
  if [[ -n "$FIXTURE_DIR" ]]; then
    if [[ -r "$FIXTURE_DIR/gpu.txt" ]]; then
      cat -- "$FIXTURE_DIR/gpu.txt" > "$raw"
    else
      : > "$raw"
      ok=0
    fi
  elif [[ -n "$GPU_QUERY_FILE" ]]; then
    if [[ -r "$GPU_QUERY_FILE" ]]; then
      cat -- "$GPU_QUERY_FILE" > "$raw"
    else
      : > "$raw"
      ok=0
    fi
  else
    local -a gpu_cmd=(
      "$NVIDIA_SMI_BIN" --query-gpu=power.draw,utilization.gpu
      --format=csv,noheader,nounits
    )
    if command -v timeout >/dev/null 2>&1; then
      gpu_cmd=(timeout 5 "${gpu_cmd[@]}")
    fi
    if ! "${gpu_cmd[@]}" > "$raw" 2>/dev/null; then
      : > "$raw"
      ok=0
    fi
  fi

  local parsed="$TMP_DIR/gpu.env"
  awk -F',' '
    function trim(x) { gsub(/^[ \t]+|[ \t]+$/, "", x); return x }
    {
      p = trim($1)
      u = trim($2)
      if (p ~ /^[0-9]+(\.[0-9]+)?$/ && u ~ /^[0-9]+(\.[0-9]+)?$/) {
        power += p
        util += u
        n++
      }
    }
    END {
      if (n == 0) {
        printf "gpu_w=NA\ngpu_util=NA\ngpu_n=0\n"
      } else {
        printf "gpu_w=%.2f\ngpu_util=%.0f\ngpu_n=%d\n", power, util / n, n
      }
    }
  ' "$raw" > "$parsed"

  local line key value
  while IFS='=' read -r key value; do
    [[ -n "$key" ]] || continue
    M["$key"]="$value"
  done < "$parsed"

  if (( ok == 0 )) || [[ "${M[gpu_n]:-0}" == "0" ]] || ! is_number "${M[gpu_w]:-NA}"; then
    M["gpu_w"]="NA"
    M["gpu_util"]="NA"
    M["gpu_n"]="0"
    add_warn "gpu_unavailable"
  fi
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
    elif ! find "$KVCACHE_DIR" -maxdepth "$DEFAULT_FIND_MAXDEPTH" -type f -name '*.tfsnap' -printf '%s\n' > "$raw" 2>/dev/null; then
      add_warn "kv_read_failed"
      : > "$raw"
    fi
  fi

  local parsed="$TMP_DIR/kv.env"
  awk '
    $1 ~ /^[0-9]+$/ { count++; bytes += $1 }
    END { printf "kv_count=%d\nkv_bytes=%.0f\n", count, bytes }
  ' "$raw" > "$parsed"

  local line key value
  while IFS='=' read -r key value; do
    [[ -n "$key" ]] || continue
    M["$key"]="$value"
  done < "$parsed"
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

build_json_line() {
  local ts epoch
  ts="$(date --iso-8601=seconds)"
  epoch="$(date +%s)"
  [[ "$ts" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.+-]+$ ]] || {
    printf 'FAIL invalid timestamp: %s\n' "$ts" >&2
    return 1
  }

  local k
  for k in running waiting prompt_total prompt_cached gen_total lat_n lat_s pre_n pre_s dec_n dec_s ttft_n ttft_s \
    ok c4 c5 unauth unauth_ok unauth_4xx kv_count kv_bytes mem_avail_mib swap_used_mib psi_some10 psi_full10 load1; do
    need_number "$k" "${M[$k]:-NA}" || return 1
  done
  need_number "gpu_n" "${M[gpu_n]:-0}" || return 1

  local gpu_w_json="null" gpu_util_json="null"
  if is_number "${M[gpu_w]:-NA}"; then
    gpu_w_json="${M[gpu_w]}"
  fi
  if is_number "${M[gpu_util]:-NA}"; then
    gpu_util_json="${M[gpu_util]}"
  fi

  local warn_json=""
  local code
  for code in "${WARN_CODES[@]}"; do
    warn_json+="${warn_json:+,}\"${code}\""
  done

  LINE="$(printf '{"ts":"%s","epoch":%s,"req":{"done":%s,"ok":%s,"c4":%s,"c5":%s,"unauth":%s,"unauth_ok":%s,"unauth4":%s,"running":%s,"waiting":%s},"tok":{"prompt":%s,"cached":%s,"gen":%s},"sec":{"lat_n":%s,"lat":%s,"pre_n":%s,"pre":%s,"dec_n":%s,"dec":%s,"ttft_n":%s,"ttft":%s},"gpu":{"scope":"rank0_gpu_rail","w":%s,"util":%s,"n":%s},"host":{"mem":%s,"swap":%s,"psi10":%s,"psif10":%s,"load1":%s},"kv":{"count":%s,"bytes":%s},"status":"%s","warn":[%s]}' \
    "$ts" "$epoch" \
    "${M[lat_n]}" "${M[ok]}" "${M[c4]}" "${M[c5]}" "${M[unauth]}" "${M[unauth_ok]}" "${M[unauth_4xx]}" "${M[running]}" "${M[waiting]}" \
    "${M[prompt_total]}" "${M[prompt_cached]}" "${M[gen_total]}" \
    "${M[lat_n]}" "${M[lat_s]}" "${M[pre_n]}" "${M[pre_s]}" "${M[dec_n]}" "${M[dec_s]}" "${M[ttft_n]}" "${M[ttft_s]}" \
    "$gpu_w_json" "$gpu_util_json" "${M[gpu_n]}" \
    "${M[mem_avail_mib]}" "${M[swap_used_mib]}" "${M[psi_some10]}" "${M[psi_full10]}" "${M[load1]}" \
    "${M[kv_count]}" "${M[kv_bytes]}" "$STATUS" "$warn_json")"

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
  mkdir -p -- "$COST_TELEMETRY_DIR"
  chmod 0750 -- "$COST_TELEMETRY_DIR" 2>/dev/null || true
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
  if ! mkdir -p -- "$COST_TELEMETRY_DIR"; then
    printf 'FAIL cost-sampler: cannot create telemetry dir %s\n' "$COST_TELEMETRY_DIR"
    exit 2
  fi
  chmod 0750 -- "$COST_TELEMETRY_DIR" 2>/dev/null || true
  if command -v flock >/dev/null 2>&1; then
    exec 9>"$COST_TELEMETRY_DIR/.sampler.lock"
    if ! flock -n 9; then
      printf 'WARN cost-sampler busy (lock held); skip this cycle\n'
      exit 1
    fi
  fi
}

print_summary() {
  local mode="${1:?mode required}"
  local hit_ratio="n/a"
  if is_number "${M[prompt_total]:-}" && awk -v p="${M[prompt_total]}" 'BEGIN { exit !(p + 0 > 0) }'; then
    hit_ratio="$(awk -v c="${M[prompt_cached]}" -v p="${M[prompt_total]}" 'BEGIN { printf "%.2f%%", (c + 0) * 100.0 / (p + 0) }')"
  fi
  printf '%s cost-sampler [%s]: done=%s prompt=%s cached=%s gen=%s hit=%s running=%s waiting=%s gpu_rail=%sW/%s%% mem_avail=%sMiB kv=%s/%sB warn=[%s]\n' \
    "$STATUS" "$mode" "${M[lat_n]:-?}" "${M[prompt_total]:-?}" "${M[prompt_cached]:-?}" "${M[gen_total]:-?}" "$hit_ratio" \
    "${M[running]:-?}" "${M[waiting]:-?}" "${M[gpu_w]:-NA}" "${M[gpu_util]:-NA}" "${M[mem_avail_mib]:-?}" \
    "${M[kv_count]:-0}" "${M[kv_bytes]:-0}" "${WARN_CODES[*]}"
}

run_once_or_check() {
  local mode="${1:?mode required}"
  TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/dsv41-cost-sampler.XXXXXX")"

  if ! fetch_metrics; then
    printf 'FAIL cost-sampler [%s]: cannot read metrics from %s\n' "$mode" "$(metric_source_description)"
    return 2
  fi
  if ! parse_metrics; then
    printf 'FAIL cost-sampler [%s]: metrics parse failed (%s)\n' "$mode" "$(metric_source_description)"
    return 2
  fi

  collect_gpu
  collect_kvcache
  collect_host

  finalize_status
  if ! build_json_line; then
    printf 'FAIL cost-sampler [%s]: could not build valid JSONL row\n' "$mode"
    return 2
  fi

  if [[ "$mode" == "check" ]]; then
    print_summary "check/no-write"
    return "$EXIT_CODE"
  fi

  local day target
  day="$(date +%Y%m%d)"
  target="$COST_TELEMETRY_DIR/${day}.jsonl"
  if ! append_line_safely "$target" "$LINE"; then
    printf 'FAIL cost-sampler [once]: append failed for %s\n' "$target"
    return 2
  fi
  if (( DO_PRUNE == 1 )); then
    prune_old_files "$COST_TELEMETRY_DIR" "$KEEP_DAYS"
  fi
  print_summary "append"
  return "$EXIT_CODE"
}

write_fixture() {
  local dir="${1:?dir required}"
  mkdir -p -- "$dir"
  printf '%s\n' \
    'tensorfold:requests_total{key="file-1",status="200"} 1205' \
    'tensorfold:requests_total{key="file-1",status="400"} 15' \
    'tensorfold:requests_total{key="file-1",status="500"} 2' \
    'tensorfold:requests_total{key="unauthenticated",status="200"} 2573' \
    'tensorfold:requests_total{key="unauthenticated",status="401"} 17' \
    'tensorfold:requests_running 0' \
    'tensorfold:requests_waiting 0' \
    'tensorfold:prompt_tokens_total 72216661' \
    'tensorfold:prompt_tokens_cached_total 65615872' \
    'tensorfold:generation_tokens_total 279298' \
    'tensorfold:request_latency_seconds_count 450' \
    'tensorfold:request_latency_seconds_sum 17575.707564' \
    'tensorfold:request_prefill_seconds_count 445' \
    'tensorfold:request_prefill_seconds_sum 6661.437677' \
    'tensorfold:request_decode_seconds_count 445' \
    'tensorfold:request_decode_seconds_sum 6704.432201' \
    'tensorfold:time_to_first_token_seconds_count 445' \
    'tensorfold:time_to_first_token_seconds_sum 9639.179627' > "$dir/metrics.txt"
  printf '%s\n' '9.20, 0' > "$dir/gpu.txt"
  printf '%s\n' '1048576' '2097152' > "$dir/tfsnap.txt"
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
  tmp="$(mktemp -d "${TMPDIR:-/tmp}/dsv41-cost-sampler-test.XXXXXX")"
  local fix="$tmp/fixture"
  local state="$tmp/state"
  write_fixture "$fix"

  export COST_TELEMETRY_DIR="$state"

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
  local line
  line="$(head -n 1 -- "$file")"
  if (( ${#line} >= MAX_LINE_BYTES )); then
    printf 'FAIL self-test: line length %d >= %d\n' "${#line}" "$MAX_LINE_BYTES"
    rm -rf -- "$tmp"
    return 2
  fi
  if (( ${#line} * 1440 >= 1048576 )); then
    printf 'FAIL self-test: projected daily bytes %d >= 1MiB\n' "$(( ${#line} * 1440 ))"
    rm -rf -- "$tmp"
    return 2
  fi

  "$py" - "$file" <<'PYTEST' || { printf 'FAIL self-test: JSON validation failed\n'; rm -rf -- "$tmp"; return 2; }
import json
import sys

with open(sys.argv[1], "r", encoding="utf-8") as fh:
    row = json.loads(fh.readline())
assert row["tok"]["prompt"] == 72216661, row
assert row["tok"]["cached"] == 65615872, row
assert row["tok"]["gen"] == 279298, row
assert row["sec"]["lat_n"] == 450, row
assert abs(row["sec"]["pre"] - 6661.437677) < 1e-6, row
assert abs(row["sec"]["dec"] - 6704.432201) < 1e-6, row
assert abs(row["sec"]["ttft"] - 9639.179627) < 1e-6, row
assert row["req"]["done"] == 450, row
assert row["req"]["running"] == 0, row
assert row["gpu"]["scope"] == "rank0_gpu_rail", row
assert row["gpu"]["w"] == 9.2, row
assert row["gpu"]["util"] == 0, row
assert row["host"]["mem"] > 0, row
assert row["kv"]["count"] == 2, row
assert row["kv"]["bytes"] == 3145728, row
raw = json.dumps(row)
for forbidden in ("api-key", "Bearer", "sk-"):
    assert forbidden not in raw, forbidden
PYTEST

  local before_lines
  before_lines="$(wc -l < "$file" | tr -d ' ')"
  set +e
  out="$("${BASH:-bash}" "$SELF_PATH" --check --fixture "$fix" 2>&1)"
  rc=$?
  set -e
  if [[ $rc -ne 0 || "$out" != PASS* ]]; then
    printf 'FAIL self-test: check expected PASS/0, got rc=%s out=%s\n' "$rc" "$out"
    rm -rf -- "$tmp"
    return 2
  fi
  [[ "$(wc -l < "$file" | tr -d ' ')" == "$before_lines" ]] || { printf 'FAIL self-test: --check wrote JSONL\n'; rm -rf -- "$tmp"; return 2; }

  # GPU 缺失 -> WARN / exit 1，仍写入 null 字段。
  local nogpu="$tmp/nogpu-fixture"
  write_fixture "$nogpu"
  rm -f -- "$nogpu/gpu.txt"
  set +e
  out="$("${BASH:-bash}" "$SELF_PATH" --once --fixture "$nogpu" --no-prune 2>&1)"
  rc=$?
  set -e
  if [[ $rc -ne 1 || "$out" != WARN* ]]; then
    printf 'FAIL self-test: missing gpu expected WARN/1, got rc=%s out=%s\n' "$rc" "$out"
    rm -rf -- "$tmp"
    return 2
  fi
  "$py" - "$file" <<'PYTEST2' || { printf 'FAIL self-test: null gpu assertion failed\n'; rm -rf -- "$tmp"; return 2; }
import json
import sys

with open(sys.argv[1], "r", encoding="utf-8") as fh:
    rows = [json.loads(line) for line in fh if line.strip()]
last = rows[-1]
assert last["gpu"]["w"] is None, last
assert last["gpu"]["util"] is None, last
assert "gpu_unavailable" in last["warn"], last
PYTEST2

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

  rm -rf -- "$tmp"
  printf 'PASS self-test: fixture sampler, line size/daily budget, null gpu warn and read-only check verified\n'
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
    printf 'FAIL cost-sampler: fixture directory not found: %s\n' "$FIXTURE_DIR"
    exit 2
  fi

  run_once_or_check "$MODE"
  exit $?
}

main "$@"
