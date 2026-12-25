#!/usr/bin/env bash
# -----------------------------------------------------------------------------
# dsv41-unit-cost-report.sh — route-a 单位算力成本与能效周报包装脚本
#
# 读取 ${COST_TELEMETRY_DIR:-/root/route-a-1214/state/cost-telemetry}/YYYYMMDD.jsonl
# （由 dsv41-cost-sampler.sh 60s 只读采样写入的 /metrics 差值、GPU rail 功率、
# 并发与 kvcache 快照），调用 tools/unit_cost_report.py 输出 Markdown / CSV：
#   - 请求量、prompt/输出 tokens、缓存命中率（完成请求用 latency count 口径）
#   - 每 1M cached/uncached prompt token 的 prefill/decode GPU 秒
#     （bench 3,257/1,629 tok/s 与运行期 prefill_time 双口径）
#   - GPU-rail Wh/1M tokens（空闲/忙分开；仅 GB10 GPU rail，不含 SoC/整机/PSU）
#   - 平均/峰值并发 vs 16 lanes、按小时突发画像
#   - 缓存节省等效 GPU 小时
#   - 可选货币化：PRICE_CNY_PER_KWH / HARDWARE_AMORT_CNY_PER_DAY
#     （未配置时不编造货币值，仅输出物理量）
#   - 阈值告警：命中率<85%、成本/1M 环比>20%、空闲占比>80%
#
# 本脚本只读 JSONL，不触碰线上服务、不重启、不打印 key/prompt。
# 报表若用 --output 写文件由 Python 侧临时文件 + 原子替换完成；【无需服务回滚】。
#
# 用法：
#   dsv41-unit-cost-report.sh [--days 7] [--format md|csv|json] [--output FILE]
#                             [--nodes 4] [--lanes 16] [--since TIME] [--until TIME]
#   dsv41-unit-cost-report.sh --once        一次性生成报告（等同默认）
#   dsv41-unit-cost-report.sh --check       检查遥测目录/最新样本新鲜度（PASS/WARN/FAIL）
#   dsv41-unit-cost-report.sh --self-test   公式/dummy 参数自测（不触碰真实遥测）
#
# 输出 PASS / WARN / FAIL，对应退出码 0 / 1 / 2。
# 环境变量：COST_TELEMETRY_DIR, PRICE_CNY_PER_KWH, HARDWARE_AMORT_CNY_PER_DAY,
#           PYTHON_BIN, UNIT_COST_PY
# -----------------------------------------------------------------------------
set -euo pipefail
umask 027

readonly SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
readonly DEPLOY_ROOT="$(cd -- "$SCRIPT_DIR/.." && pwd -P)"
readonly PY_SCRIPT="${UNIT_COST_PY:-$DEPLOY_ROOT/tools/unit_cost_report.py}"

usage() {
  awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0"
}

find_python() {
  local candidate
  for candidate in "${PYTHON_BIN:-}" python3 python; do
    [[ -n "$candidate" ]] || continue
    if command -v "$candidate" >/dev/null 2>&1 && "$candidate" -c 'import sys' >/dev/null 2>&1; then
      printf '%s\n' "$candidate"
      return 0
    fi
  done
  return 1
}

require_python_script() {
  local py="${1:?python required}"
  if [[ ! -r "$PY_SCRIPT" ]]; then
    printf 'FAIL unit-cost-report: python helper not found: %s\n' "$PY_SCRIPT" >&2
    return 1
  fi
  "$py" -c 'import sys' >/dev/null 2>&1
}

run_check_tests() {
  local py="${1:?python required}"
  local tmp
  tmp="$(mktemp -d "${TMPDIR:-/tmp}/dsv41-unit-cost-check.XXXXXX")"
  local rc=0 out
  local now day
  now="$(date +%s)"
  day="$(date +%Y%m%d)"
  printf '{"ts":"fixture","epoch":%s,"status":"PASS"}\n' "$now" > "$tmp/${day}.jsonl"

  set +e
  out="$("$py" "$PY_SCRIPT" --dir "$tmp" --check --now "$now" --stale-minutes 10 2>&1)"
  rc=$?
  set -e
  if [[ $rc -ne 0 || "$out" != PASS* ]]; then
    printf 'FAIL self-test: fresh check expected PASS/0, got rc=%s out=%s\n' "$rc" "$out"
    rm -rf -- "$tmp"
    return 2
  fi

  set +e
  out="$("$py" "$PY_SCRIPT" --dir "$tmp" --check --now "$(( now + 3600 ))" --stale-minutes 10 2>&1)"
  rc=$?
  set -e
  if [[ $rc -ne 1 || "$out" != WARN* ]]; then
    printf 'FAIL self-test: stale check expected WARN/1, got rc=%s out=%s\n' "$rc" "$out"
    rm -rf -- "$tmp"
    return 2
  fi

  set +e
  out="$("$py" "$PY_SCRIPT" --dir "$tmp/missing" --check 2>&1)"
  rc=$?
  set -e
  if [[ $rc -ne 2 || "$out" != FAIL* ]]; then
    printf 'FAIL self-test: missing dir check expected FAIL/2, got rc=%s out=%s\n' "$rc" "$out"
    rm -rf -- "$tmp"
    return 2
  fi

  set +e
  out="$("$py" "$PY_SCRIPT" --dir "$tmp" --since bogus 2>&1)"
  rc=$?
  set -e
  if [[ $rc -ne 2 || "$out" != *FAIL* ]]; then
    printf 'FAIL self-test: invalid --since expected FAIL/2, got rc=%s out=%s\n' "$rc" "$out"
    rm -rf -- "$tmp"
    return 2
  fi

  mkdir -p "$tmp/outdir"
  set +e
  out="$("$py" "$PY_SCRIPT" --dir "$tmp" --output "$tmp/outdir" 2>&1)"
  rc=$?
  set -e
  if [[ $rc -ne 2 || "$out" != *FAIL* ]]; then
    printf 'FAIL self-test: unwritable --output expected FAIL/2, got rc=%s out=%s\n' "$rc" "$out"
    rm -rf -- "$tmp"
    return 2
  fi

  rm -rf -- "$tmp"
  return 0
}

self_test() {
  local py
  if ! py="$(find_python)"; then
    printf 'FAIL unit-cost-report self-test: python3/python not found\n'
    return 2
  fi
  if ! require_python_script "$py"; then
    return 2
  fi
  local rc=0
  set +e
  "$py" "$PY_SCRIPT" --self-test
  rc=$?
  set -e
  if [[ $rc -ne 0 ]]; then
    printf 'FAIL unit-cost-report self-test: python report self-test failed (rc=%s)\n' "$rc"
    return 2
  fi
  if ! run_check_tests "$py"; then
    return 2
  fi
  printf 'PASS self-test: unit-cost-report wrapper, check mode and dummy-price formula self-test verified\n'
  return 0
}

main() {
  local py
  if ! py="$(find_python)"; then
    printf 'FAIL unit-cost-report: python3/python not found\n'
    exit 2
  fi
  if ! require_python_script "$py"; then
    exit 2
  fi

  local -a args=()
  local mode="report"
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --self-test)
        mode="self-test"
        shift
        ;;
      --once)
        mode="report"
        shift
        ;;
      --check)
        mode="check"
        shift
        ;;
      -h|--help)
        usage
        exit 0
        ;;
      *)
        args+=("$1")
        shift
        ;;
    esac
  done

  if [[ "$mode" == "self-test" ]]; then
    self_test
    exit $?
  fi

  local rc=0
  set +e
  if [[ "$mode" == "check" ]]; then
    "$py" "$PY_SCRIPT" --check ${args[@]+"${args[@]}"}
    rc=$?
  else
    "$py" "$PY_SCRIPT" ${args[@]+"${args[@]}"}
    rc=$?
  fi
  set -e

  case "$rc" in
    0) printf 'PASS unit-cost-report (exit 0)\n' >&2 ;;
    1) printf 'WARN unit-cost-report (exit 1)\n' >&2 ;;
    *) printf 'FAIL unit-cost-report (exit %s)\n' "$rc" >&2 ;;
  esac
  exit "$rc"
}

main "$@"
