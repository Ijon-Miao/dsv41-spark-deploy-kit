#!/usr/bin/env bash
# -----------------------------------------------------------------------------
# drift-check.sh — read-only SHA-256 drift gate for the route-a deployment.
#
# 只读脚本【无需回滚】：不写任何文件，也不自动修复。
# Compares running files, engine artifacts and installed systemd units against
# the manifest written only by release-route-a.sh --apply:
#   /root/route-a-1214/state/deploy-manifest.sha256
#
# Output: DRIFT PASS|WARN|FAIL and exit code 0 (PASS), 1 (WARN), 2 (FAIL).
#   FAIL: manifest missing/malformed, tracked file missing or changed/symlinked.
#   WARN: untracked extra files in tracked deployment directories.
#
# Usage:
#   ./drift-check.sh [--manifest PATH] [--help]
#   DRIFT_MANIFEST=/path/to/deploy-manifest.sha256 ./drift-check.sh
# -----------------------------------------------------------------------------
set -euo pipefail

readonly EXIT_PASS=0
readonly EXIT_WARN=1
readonly EXIT_FAIL=2

BASE_DIR="${DRIFT_BASE_DIR:-/root/route-a-1214}"
MANIFEST_FILE="${DRIFT_MANIFEST:-${BASE_DIR}/state/deploy-manifest.sha256}"

# Print the header comment block as usage text.
usage() {
  awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0"
}

# Parse optional command line flags.
# Args: "$@" — optional --manifest PATH / --help.
parse_args() {
  while (( $# > 0 )); do
    case "$1" in
      --manifest)
        [[ $# -ge 2 && -n "$2" ]] || { printf 'DRIFT FAIL: --manifest needs a path\n' >&2; exit "$EXIT_FAIL"; }
        MANIFEST_FILE="$2"
        shift 2
        ;;
      -h|--help)
        usage
        exit "$EXIT_PASS"
        ;;
      *)
        printf 'DRIFT FAIL: unknown argument: %s\n' "$1" >&2
        exit "$EXIT_FAIL"
        ;;
    esac
  done
}

# Print a DRIFT FAIL result and exit 2.
# Args: $1 — reason.
fail_now() {
  printf 'DRIFT FAIL: %s\n' "${1:?reason required}"
  exit "$EXIT_FAIL"
}

main() {
  local line line_number=0 expected actual path tracked verified=0
  local -a failures=()
  local -a warnings=()
  local -a tracked_paths=()
  local -A seen_paths=()
  local -a scan_dirs=()

  parse_args "$@"

  [[ -f "$MANIFEST_FILE" && -r "$MANIFEST_FILE" ]] ||
    fail_now "manifest missing or unreadable: $MANIFEST_FILE (only release-route-a.sh --apply writes it)"

  # Manifest lines are sha256sum-compatible: "<64 hex>  <absolute path>".
  while IFS= read -r line || [[ -n "$line" ]]; do
    line="${line%$'\r'}"
    line_number=$((line_number + 1))
    [[ -n "$line" ]] || continue
    [[ "$line" =~ ^[[:space:]]*# ]] && continue
    if [[ ! "$line" =~ ^([0-9a-fA-F]{64})[[:space:]]+\*?(.+)$ ]]; then
      failures+=("line $line_number is malformed (expected sha256sum format)")
      continue
    fi
    expected="${BASH_REMATCH[1],,}"
    path="${BASH_REMATCH[2]}"
    path="${path%"${path##*[![:space:]]}"}"
    [[ "$path" == /* ]] || {
      failures+=("line $line_number has a non-absolute path: $path")
      continue
    }
    if [[ -n "${seen_paths[$path]+x}" ]]; then
      failures+=("duplicate manifest entry: $path")
      continue
    fi
    seen_paths["$path"]=1
    tracked_paths+=("$path")

    if [[ -L "$path" ]]; then
      failures+=("tracked path is now a symlink: $path")
      continue
    fi
    if [[ ! -e "$path" ]]; then
      failures+=("missing tracked file: $path")
      continue
    fi
    if [[ ! -f "$path" ]]; then
      failures+=("tracked path is not a regular file: $path")
      continue
    fi
    actual="$(sha256sum -- "$path" 2>/dev/null | awk '{print $1}' || true)"
    actual="${actual,,}"
    if [[ -z "$actual" ]]; then
      failures+=("cannot compute sha256: $path")
      continue
    fi
    if [[ "$actual" != "$expected" ]]; then
      failures+=("sha256 mismatch: $path (expected ${expected:0:12}, actual ${actual:0:12})")
      continue
    fi
    verified=$((verified + 1))
  done < "$MANIFEST_FILE"

  if (( ${#tracked_paths[@]} == 0 )); then
    fail_now "manifest has no sha256 entries: $MANIFEST_FILE"
  fi

  # Untracked files in deployment-owned directories are a warning, not a repair trigger.
  scan_dirs=(
    "$BASE_DIR/scripts"
    "$BASE_DIR/systemd"
    "$BASE_DIR/ops"
    "$BASE_DIR/tools"
    "$BASE_DIR/docs"
    "$BASE_DIR/engine"
  )
  local directory extra
  for directory in "${scan_dirs[@]}"; do
    [[ -d "$directory" ]] || continue
    while IFS= read -r extra; do
      [[ -n "$extra" ]] || continue
      if [[ -z "${seen_paths[$extra]+x}" ]]; then
        warnings+=("untracked file: $extra")
      fi
    done < <(find "$directory" -type f -printf '%p\n' 2>/dev/null | LC_ALL=C sort)
  done

  if (( ${#failures[@]} > 0 )); then
    printf 'DRIFT FAIL: %d failure(s), %d warning(s), verified=%d of %d entries (%s)\n' \
      "${#failures[@]}" "${#warnings[@]}" "$verified" "${#tracked_paths[@]}" "$MANIFEST_FILE"
    for item in "${failures[@]}"; do printf '  FAIL: %s\n' "$item"; done
    for item in "${warnings[@]}"; do printf '  WARN: %s\n' "$item"; done
    exit "$EXIT_FAIL"
  fi

  if (( ${#warnings[@]} > 0 )); then
    printf 'DRIFT WARN: all %d tracked files match, but %d untracked file(s) found (%s)\n' \
      "$verified" "${#warnings[@]}" "$MANIFEST_FILE"
    for item in "${warnings[@]}"; do printf '  WARN: %s\n' "$item"; done
    exit "$EXIT_WARN"
  fi

  printf 'DRIFT PASS: %d files match %s\n' "$verified" "$MANIFEST_FILE"
  exit "$EXIT_PASS"
}

main "$@"
