#!/usr/bin/env bash
# -----------------------------------------------------------------------------
# docs-check.sh — read-only API capability documentation gate for route-a.
#
# 只读脚本【无需回滚】：不写任何文件，不修改 docs，也不自动修复。
# Runs tools/gen-api-docs.js --check, which validates:
#   (a) every routes.zig Id enum entry and every route dispatched by
#       anthropic.zig / tokens.zig / responses.zig has an endpoint table entry
#       and appears in both generated docs
#   (b) every cli.zig flag (native subset = capabilities --json serve.flags)
#       appears in docs/api-reference.md
#   (c) every serve --flag mentioned in deploy/README.md or the 1214 handbook
#       exists in cli.zig's flag table
#   (d) docs/api-reference.md and docs/openapi.json match the generated content
#
# Output: PASS (exit 0), WARN (exit 1), FAIL (exit 2).
# Regenerate docs with: node tools/gen-api-docs.js
#
# Usage:
#   ./docs-check.sh [--help]
# -----------------------------------------------------------------------------
set -euo pipefail

readonly EXIT_PASS=0
readonly EXIT_WARN=1
readonly EXIT_FAIL=2

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
readonly SCRIPT_DIR
readonly GEN="${SCRIPT_DIR}/gen-api-docs.js"

usage() {
  sed -n '2,20p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
}

fail_now() {
  local reason="${1:?reason required}"
  printf 'FAIL docs-check: %s\n' "$reason" >&2
  exit "$EXIT_FAIL"
}

parse_args() {
  local arg=""
  for arg in "$@"; do
    case "$arg" in
      -h|--help) usage; exit "$EXIT_PASS" ;;
      *) fail_now "unknown argument: ${arg} (paths are resolved relative to this tool)" ;;
    esac
  done
}

main() {
  local rc=0
  parse_args "$@"

  if [[ ! -f "$GEN" ]]; then
    fail_now "missing generator: ${GEN}"
  fi
  if ! command -v node >/dev/null 2>&1; then
    fail_now "node is not installed; cannot run ${GEN} --check"
  fi

  node "$GEN" --check || rc=$?
  case "$rc" in
    0)
      printf 'PASS docs-check: capability docs are fresh and routes/flags gates pass\n'
      exit "$EXIT_PASS"
      ;;
    1)
      printf 'WARN docs-check: capability docs gate passed with warnings (see above)\n'
      exit "$EXIT_WARN"
      ;;
    *)
      printf 'FAIL docs-check: capability docs gate failed (exit %d); fix the items above or regenerate with: node tools/gen-api-docs.js\n' "$rc" >&2
      exit "$EXIT_FAIL"
      ;;
  esac
}

main "$@"
