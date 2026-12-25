#!/usr/bin/env bash
# -----------------------------------------------------------------------------
# dsv41-api-whitelist.sh — restrict tcp/8888 to loopback, management network,
# and RoCE fabric by maintaining an iptables chain dedicated to the API port.
#
# Actions:
#   apply    (default) create/refresh the chain and attach it to INPUT
#   flush    detach, empty, and delete the chain
#   reapply  flush followed by apply
#
# Options:
#   --dry-run   print the commands that would run; make no changes
#   --self-test run an offline fixture with a mock iptables (mktemp only)
#   -h|--help   show this help
#
# The chain only matches tcp/8888; SSH and other services are untouched.
# Runtime checks are performed by scripts/recovery-readiness.sh and
# scripts/drift-check.sh; the host-wide ports are handled by
# dsv41-host-whitelist.sh (DSV41_HOST).
# -----------------------------------------------------------------------------
set -euo pipefail

readonly SCRIPT_PATH="$(readlink -f "${BASH_SOURCE[0]}" 2>/dev/null || printf '%s' "${BASH_SOURCE[0]}")"
readonly CHAIN_NAME="DSV41_API"
readonly API_PORT=8888
IPTABLES_BIN="${IPTABLES_BIN:-iptables}"
readonly -a ALLOWED_SOURCES=("10.0.0.0/8" "192.168.0.0/16")
readonly VALID_ACTIONS=("apply" "flush" "reapply")
readonly EXIT_USAGE=2

DRY_RUN=0

# Print usage.
usage() {
  sed -n '2,18p' "$SCRIPT_PATH" | sed 's/^# \{0,1\}//'
}

# Print usage and exit with the usage status.
print_usage() {
  printf 'usage: %s [apply|flush|reapply] [--dry-run|--self-test]\n' "$(basename -- "$0")" >&2
  exit "$EXIT_USAGE"
}

# Validate the optional action argument.
# Args: $1 — action, empty defaults to apply.
validate_action() {
  local action="${1:-apply}"
  local allowed

  for allowed in "${VALID_ACTIONS[@]}"; do
    [[ "$action" == "$allowed" ]] && return 0
  done
  print_usage
}

# Run one iptables command (or print it in dry-run mode).
# Args: "$@" — iptables arguments.
run_ipt() {
  if (( DRY_RUN )); then
    printf '[dry-run] %s %s\n' "$IPTABLES_BIN" "$*"
    return 0
  fi
  "$IPTABLES_BIN" "$@"
}

# Ensure the iptables binary exists and the script runs as root.
require_iptables() {
  command -v "$IPTABLES_BIN" >/dev/null 2>&1 || {
    printf '%s: iptables not found: %s\n' "$(basename -- "$0")" "$IPTABLES_BIN" >&2
    exit 1
  }
  if [[ "${WHITELIST_SKIP_ROOT_CHECK:-0}" != "1" ]] && [[ "$(id -u)" -ne 0 ]]; then
    printf '%s: run as root\n' "$(basename -- "$0")" >&2
    exit 1
  fi
}

# Detach the INPUT jump rule, then flush and delete the chain.
flush_chain() {
  run_ipt -D INPUT -p tcp --dport "$API_PORT" -j "$CHAIN_NAME" 2>/dev/null || true
  run_ipt -F "$CHAIN_NAME" 2>/dev/null || true
  run_ipt -X "$CHAIN_NAME" 2>/dev/null || true
}

# Create (or empty) the chain, append allow/drop rules, and attach it to INPUT.
apply_chain() {
  local source_network

  run_ipt -N "$CHAIN_NAME" 2>/dev/null || run_ipt -F "$CHAIN_NAME"
  run_ipt -A "$CHAIN_NAME" -i lo -j ACCEPT
  for source_network in "${ALLOWED_SOURCES[@]}"; do
    run_ipt -A "$CHAIN_NAME" -s "$source_network" -j ACCEPT
  done
  run_ipt -A "$CHAIN_NAME" -j DROP
  if (( DRY_RUN )); then
    run_ipt -C INPUT -p tcp --dport "$API_PORT" -j "$CHAIN_NAME"
    run_ipt -A INPUT -p tcp --dport "$API_PORT" -j "$CHAIN_NAME"
  else
    "$IPTABLES_BIN" -C INPUT -p tcp --dport "$API_PORT" -j "$CHAIN_NAME" 2>/dev/null || \
      "$IPTABLES_BIN" -A INPUT -p tcp --dport "$API_PORT" -j "$CHAIN_NAME"
  fi
}

# Offline self-test using a mock iptables in a private mktemp directory.
run_self_test() {
  local tmp mock log rc=0
  tmp="$(mktemp -d "${TMPDIR:-/tmp}/dsv41-api-whitelist-selftest.XXXXXX")" || return 2
  mock="$tmp/bin"
  log="$tmp/iptables.log"
  mkdir -p "$mock"
  cat >"$mock/iptables" <<'MOCK_IPT'
#!/usr/bin/env bash
printf '%s\n' "$*" >>"${MOCK_IPT_LOG:?}"
if [[ "${1:-}" == "-C" ]]; then
  exit 1
fi
exit 0
MOCK_IPT
  chmod +x "$mock/iptables"
  : >"$log"

  local expected
  if ! env PATH="$mock:$PATH" MOCK_IPT_LOG="$log" IPTABLES_BIN="$mock/iptables" \
      WHITELIST_SKIP_ROOT_CHECK=1 bash "$SCRIPT_PATH" apply >/dev/null 2>&1; then
    printf 'FAIL self-test: apply failed\n' >&2
    rc=2
  fi
  expected=(
    "-N DSV41_API"
    "-A DSV41_API -i lo -j ACCEPT"
    "-A DSV41_API -s 10.0.0.0/8 -j ACCEPT"
    "-A DSV41_API -s 192.168.0.0/16 -j ACCEPT"
    "-A DSV41_API -j DROP"
    "-A INPUT -p tcp --dport 8888 -j DSV41_API"
  )
  local line
  for line in "${expected[@]}"; do
    if ! grep -qxF -- "$line" "$log"; then
      printf 'FAIL self-test: missing iptables call: %s\n' "$line" >&2
      rc=2
    fi
  done

  : >"$log"
  if ! env PATH="$mock:$PATH" MOCK_IPT_LOG="$log" IPTABLES_BIN="$mock/iptables" \
      WHITELIST_SKIP_ROOT_CHECK=1 bash "$SCRIPT_PATH" flush >/dev/null 2>&1; then
    printf 'FAIL self-test: flush failed\n' >&2
    rc=2
  fi
  for line in "-D INPUT -p tcp --dport 8888 -j DSV41_API" "-F DSV41_API" "-X DSV41_API"; do
    if ! grep -qxF -- "$line" "$log"; then
      printf 'FAIL self-test: missing flush call: %s\n' "$line" >&2
      rc=2
    fi
  done

  : >"$log"
  if ! env PATH="$mock:$PATH" MOCK_IPT_LOG="$log" IPTABLES_BIN="$mock/iptables" \
      WHITELIST_SKIP_ROOT_CHECK=1 bash "$SCRIPT_PATH" --dry-run apply >/dev/null 2>&1; then
    printf 'FAIL self-test: dry-run failed\n' >&2
    rc=2
  fi
  if [[ -s "$log" ]]; then
    printf 'FAIL self-test: --dry-run executed iptables\n' >&2
    rc=2
  fi

  rm -rf -- "$tmp"
  if (( rc == 0 )); then
    printf 'SELF-TEST PASS dsv41-api-whitelist (apply/flush/dry-run)\n'
  fi
  return "$rc"
}

# Entry point.
main() {
  local -a positional=()
  local arg

  for arg in "$@"; do
    case "$arg" in
      --dry-run) DRY_RUN=1 ;;
      --self-test)
        run_self_test
        exit $?
        ;;
      -h|--help)
        usage
        exit 0
        ;;
      -*) print_usage ;;
      *) positional+=("$arg") ;;
    esac
  done
  (( ${#positional[@]} <= 1 )) || print_usage
  local action="${positional[0]:-apply}"
  validate_action "$action"
  if (( DRY_RUN == 0 )); then
    require_iptables
  fi

  case "$action" in
    apply) apply_chain ;;
    flush) flush_chain ;;
    reapply)
      flush_chain
      apply_chain
      ;;
  esac
}

main "$@"
