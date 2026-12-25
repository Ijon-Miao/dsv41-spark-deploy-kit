#!/usr/bin/env bash
# -----------------------------------------------------------------------------
# dsv41-host-whitelist.sh — host-layer source allow-list for route-a nodes.
#
# Maintains the dedicated DSV41_HOST iptables chain (never edits service bindings);
# the API tcp/8888 chain DSV41_API remains owned by dsv41-api-whitelist.sh
# (dsv41-api-whitelist.service), so both chains are installed/enabled together.
#
# DSV41_HOST is attached to INPUT for tcp/22,5900,8090,9101 (SSH, VNC, fanboard,
# nv-monitor). Rules (in order):
#   1. -m conntrack --ctstate ESTABLISHED,RELATED -j ACCEPT  (keeps live sessions)
#   2. -i lo -j ACCEPT
#   3. -s 10.0.0.0/8 -j ACCEPT      (management network)
#   4. -s 192.168.0.0/16 -j ACCEPT    (RoCE fabric / host direct link)
#   5. -j DROP
# INPUT jumps are inserted per port and are idempotent (-C before -I).
#
# IPv6: if a global IPv6 address exists AND any managed port has an IPv6
# listener ([::]:port) AND ip6tables is available, a symmetric DSV41_HOST chain
# (ESTABLISHED,RELATED + -i lo ACCEPT + DROP; the management/fabric CIDRs are
# IPv4-only) is applied with ip6tables. Otherwise IPv6 is skipped and logged.
#
# Actions:
#   apply    (default) create/refresh DSV41_HOST and attach it to INPUT
#   flush    detach, empty, and delete DSV41_HOST (IPv4 and IPv6 when present)
#   reapply  flush followed by apply
#
# Options:
#   --dry-run   print the plan/commands that would run; make no changes
#   --self-test run an offline fixture with mock iptables/ip6tables/ss/ip
#   -h|--help   show this help
# -----------------------------------------------------------------------------
set -euo pipefail

readonly SCRIPT_PATH="$(readlink -f "${BASH_SOURCE[0]}" 2>/dev/null || printf '%s' "${BASH_SOURCE[0]}")"
readonly CHAIN_HOST="DSV41_HOST"
readonly -a HOST_PORTS=(22 5900 8090 9101)
readonly -a ALLOWED_SOURCES=("10.0.0.0/8" "192.168.0.0/16")
readonly VALID_ACTIONS=("apply" "flush" "reapply")
readonly EXIT_USAGE=2

IPTABLES_BIN="${IPTABLES_BIN:-iptables}"
IP6TABLES_BIN="${IP6TABLES_BIN:-ip6tables}"
SS_BIN="${SS_BIN:-ss}"
IP_BIN="${IP_BIN:-ip}"

DRY_RUN=0

usage() {
  sed -n '2,30p' "$SCRIPT_PATH" | sed 's/^# \{0,1\}//'
}

print_usage() {
  printf 'usage: %s [apply|flush|reapply] [--dry-run|--self-test]\n' "$(basename -- "$0")" >&2
  exit "$EXIT_USAGE"
}

validate_action() {
  local action="${1:-apply}" allowed
  for allowed in "${VALID_ACTIONS[@]}"; do
    [[ "$action" == "$allowed" ]] && return 0
  done
  print_usage
}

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

# True when any managed port has an IPv6 listener and a global IPv6 address exists.
ipv6_needed() {
  command -v "$IP6TABLES_BIN" >/dev/null 2>&1 || return 1
  command -v "$SS_BIN" >/dev/null 2>&1 || return 1
  command -v "$IP_BIN" >/dev/null 2>&1 || return 1
  "$IP_BIN" -6 addr show scope global 2>/dev/null | grep -q 'inet6' || return 1
  local listeners port
  listeners="$("$SS_BIN" -ltn 2>/dev/null || true)"
  for port in "${HOST_PORTS[@]}"; do
    if grep -Eq "(\[::\]:|:::|\\*:)${port}([^0-9]|$)" <<<"$listeners"; then
      return 0
    fi
  done
  return 1
}

# Args: $1 — iptables/ip6tables binary; $2 — 1 for IPv6 (no IPv4 source CIDRs).
apply_host_chain() {
  local ipt="${1:?iptables binary required}" ipv6="${2:-0}" source port
  if (( DRY_RUN )); then
    printf '[dry-run] %s -N %s || -F %s\n' "$ipt" "$CHAIN_HOST" "$CHAIN_HOST"
    printf '[dry-run] %s -A %s -m conntrack --ctstate ESTABLISHED,RELATED -j ACCEPT\n' "$ipt" "$CHAIN_HOST"
    printf '[dry-run] %s -A %s -i lo -j ACCEPT\n' "$ipt" "$CHAIN_HOST"
    if [[ "$ipv6" != "1" ]]; then
      for source in "${ALLOWED_SOURCES[@]}"; do
        printf '[dry-run] %s -A %s -s %s -j ACCEPT\n' "$ipt" "$CHAIN_HOST" "$source"
      done
    fi
    printf '[dry-run] %s -A %s -j DROP\n' "$ipt" "$CHAIN_HOST"
    for port in "${HOST_PORTS[@]}"; do
      printf '[dry-run] %s -C INPUT -p tcp --dport %s -j %s || %s -I INPUT 1 -p tcp --dport %s -j %s\n' \
        "$ipt" "$port" "$CHAIN_HOST" "$ipt" "$port" "$CHAIN_HOST"
    done
    return 0
  fi
  "$ipt" -N "$CHAIN_HOST" 2>/dev/null || "$ipt" -F "$CHAIN_HOST"
  "$ipt" -A "$CHAIN_HOST" -m conntrack --ctstate ESTABLISHED,RELATED -j ACCEPT
  "$ipt" -A "$CHAIN_HOST" -i lo -j ACCEPT
  if [[ "$ipv6" != "1" ]]; then
    for source in "${ALLOWED_SOURCES[@]}"; do
      "$ipt" -A "$CHAIN_HOST" -s "$source" -j ACCEPT
    done
  fi
  "$ipt" -A "$CHAIN_HOST" -j DROP
  for port in "${HOST_PORTS[@]}"; do
    "$ipt" -C INPUT -p tcp --dport "$port" -j "$CHAIN_HOST" 2>/dev/null || \
      "$ipt" -I INPUT 1 -p tcp --dport "$port" -j "$CHAIN_HOST"
  done
}

flush_chain_v4() {
  local ipt="${1:-$IPTABLES_BIN}" port
  if (( DRY_RUN )); then
    for port in "${HOST_PORTS[@]}"; do
      printf '[dry-run] %s -D INPUT -p tcp --dport %s -j %s\n' "$ipt" "$port" "$CHAIN_HOST"
    done
    printf '[dry-run] %s -F/-X %s\n' "$ipt" "$CHAIN_HOST"
    return 0
  fi
  for port in "${HOST_PORTS[@]}"; do
    "$ipt" -D INPUT -p tcp --dport "$port" -j "$CHAIN_HOST" 2>/dev/null || true
  done
  "$ipt" -F "$CHAIN_HOST" 2>/dev/null || true
  "$ipt" -X "$CHAIN_HOST" 2>/dev/null || true
}

flush_chain_v6() {
  local port
  command -v "$IP6TABLES_BIN" >/dev/null 2>&1 || return 0
  if (( DRY_RUN )); then
    for port in "${HOST_PORTS[@]}"; do
      printf '[dry-run] %s -D INPUT -p tcp --dport %s -j %s\n' "$IP6TABLES_BIN" "$port" "$CHAIN_HOST"
    done
    printf '[dry-run] %s -F/-X %s\n' "$IP6TABLES_BIN" "$CHAIN_HOST"
    return 0
  fi
  for port in "${HOST_PORTS[@]}"; do
    "$IP6TABLES_BIN" -D INPUT -p tcp --dport "$port" -j "$CHAIN_HOST" 2>/dev/null || true
  done
  "$IP6TABLES_BIN" -F "$CHAIN_HOST" 2>/dev/null || true
  "$IP6TABLES_BIN" -X "$CHAIN_HOST" 2>/dev/null || true
}

apply_all() {
  apply_host_chain "$IPTABLES_BIN" 0
  if ipv6_needed; then
    if (( DRY_RUN )); then
      apply_host_chain "$IP6TABLES_BIN" 1
    else
      apply_host_chain "$IP6TABLES_BIN" 1
      printf 'INFO ipv6_whitelist=applied chain=%s ports=%s (ip6tables; management/fabric CIDRs are IPv4-only so only ESTABLISHED/lo are allowed)\n' \
        "$CHAIN_HOST" "${HOST_PORTS[*]}"
    fi
  else
    printf 'INFO ipv6_whitelist=skipped reason=no_global_ipv6_or_listener_or_ip6tables\n'
  fi
}

flush_all() {
  flush_chain_v6
  flush_chain_v4 "$IPTABLES_BIN"
}

run_self_test() {
  local tmp mock log rc=0
  tmp="$(mktemp -d "${TMPDIR:-/tmp}/dsv41-host-whitelist-selftest.XXXXXX")" || return 2
  mock="$tmp/bin"
  log="$tmp/iptables.log"
  local log6="$tmp/ip6tables.log"
  mkdir -p "$mock"
  cat >"$mock/iptables" <<'MOCK_IPT'
#!/usr/bin/env bash
printf '%s\n' "$*" >>"${MOCK_IPT_LOG:?}"
[[ "${1:-}" == "-C" ]] && exit 1
exit 0
MOCK_IPT
  cp "$mock/iptables" "$mock/ip6tables"
  cat >"$mock/ss" <<'MOCK_SS'
#!/usr/bin/env bash
printf '%s\n' "${MOCK_SS_OUT:-}"
MOCK_SS
  cat >"$mock/ip" <<'MOCK_IP'
#!/usr/bin/env bash
printf '%s\n' "${MOCK_IP_OUT:-}"
MOCK_IP
  chmod +x "$mock/iptables" "$mock/ip6tables" "$mock/ss" "$mock/ip"
  : >"$log"
  : >"$log6"

  local common_env=(
    PATH="$mock:$PATH"
    IPTABLES_BIN="$mock/iptables"
    IP6TABLES_BIN="$mock/ip6tables"
    SS_BIN="$mock/ss"
    IP_BIN="$mock/ip"
    WHITELIST_SKIP_ROOT_CHECK=1
  )
  # IPv4 apply (no global IPv6: ipv6 skipped)
  if ! env "${common_env[@]}" MOCK_IPT_LOG="$log" MOCK_IP_OUT="" MOCK_SS_OUT="" \
      bash "$SCRIPT_PATH" apply >/dev/null 2>&1; then
    printf 'FAIL self-test: apply failed\n' >&2
    rc=2
  fi
  local expected=(
    "-N DSV41_HOST"
    "-A DSV41_HOST -m conntrack --ctstate ESTABLISHED,RELATED -j ACCEPT"
    "-A DSV41_HOST -i lo -j ACCEPT"
    "-A DSV41_HOST -s 10.0.0.0/8 -j ACCEPT"
    "-A DSV41_HOST -s 192.168.0.0/16 -j ACCEPT"
    "-A DSV41_HOST -j DROP"
    "-I INPUT 1 -p tcp --dport 22 -j DSV41_HOST"
    "-I INPUT 1 -p tcp --dport 5900 -j DSV41_HOST"
    "-I INPUT 1 -p tcp --dport 8090 -j DSV41_HOST"
    "-I INPUT 1 -p tcp --dport 9101 -j DSV41_HOST"
  )
  local line
  for line in "${expected[@]}"; do
    if ! grep -qxF -- "$line" "$log"; then
      printf 'FAIL self-test: missing iptables call: %s\n' "$line" >&2
      rc=2
    fi
  done

  # Reapply must flush first, then apply.
  : >"$log"
  if ! env "${common_env[@]}" MOCK_IPT_LOG="$log" MOCK_IP_OUT="" MOCK_SS_OUT="" \
      bash "$SCRIPT_PATH" reapply >/dev/null 2>&1; then
    printf 'FAIL self-test: reapply failed\n' >&2
    rc=2
  fi
  for line in "-D INPUT -p tcp --dport 22 -j DSV41_HOST" "-F DSV41_HOST" "-X DSV41_HOST"; do
    if ! grep -qxF -- "$line" "$log"; then
      printf 'FAIL self-test: missing reapply flush call: %s\n' "$line" >&2
      rc=2
    fi
  done

  # IPv6: global address + [::]:22 listener -> symmetric ip6tables chain.
  : >"$log"
  : >"$log6"
  if ! env "${common_env[@]}" MOCK_IPT_LOG="$log6" MOCK_IP_OUT="inet6 2001:db8::1/64 scope global dynamic" \
      MOCK_SS_OUT="State Recv-Q Send-Q Local Address:Port Peer Address:Port
LISTEN 0 4096 [::]:22 [::]:*" \
      bash "$SCRIPT_PATH" apply >/dev/null 2>&1; then
    printf 'FAIL self-test: ipv6 apply failed\n' >&2
    rc=2
  fi
  for line in \
      "-A DSV41_HOST -m conntrack --ctstate ESTABLISHED,RELATED -j ACCEPT" \
      "-A DSV41_HOST -i lo -j ACCEPT" \
      "-A DSV41_HOST -j DROP" \
      "-I INPUT 1 -p tcp --dport 22 -j DSV41_HOST"; do
    if ! grep -qxF -- "$line" "$log6"; then
      printf 'FAIL self-test: missing ip6tables call: %s\n' "$line" >&2
      rc=2
    fi
  done

  # Dry-run executes nothing.
  : >"$log"
  if ! env "${common_env[@]}" MOCK_IPT_LOG="$log" MOCK_IP_OUT="" MOCK_SS_OUT="" \
      bash "$SCRIPT_PATH" --dry-run apply >/dev/null 2>&1; then
    printf 'FAIL self-test: dry-run failed\n' >&2
    rc=2
  fi
  if [[ -s "$log" ]]; then
    printf 'FAIL self-test: --dry-run executed iptables\n' >&2
    rc=2
  fi

  rm -rf -- "$tmp"
  if (( rc == 0 )); then
    printf 'SELF-TEST PASS dsv41-host-whitelist (host chain, reapply, ipv6, dry-run)\n'
  fi
  return "$rc"
}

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
    apply) apply_all ;;
    flush) flush_all ;;
    reapply)
      flush_all
      apply_all
      ;;
  esac
}

main "$@"
