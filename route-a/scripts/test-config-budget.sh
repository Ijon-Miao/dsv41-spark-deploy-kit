#!/usr/bin/env bash
# Read-only self-test for config.sh prompt-cache / thinking-budget validation.
# 【无需回滚】only sources config.sh in subshells and reads start.sh text; writes no files.
# Exit codes: 0=PASS, 1=WARN, 2=FAIL.
set -euo pipefail

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
config="$script_dir/config.sh"
start_sh="$script_dir/../start.sh"
passed=0
failed=0
skipped=0

check_ok() {
  local label="$1"
  shift
  if "$@" >/dev/null 2>&1; then
    printf 'PASS %s\n' "$label"
    passed=$((passed + 1))
  else
    printf 'FAIL %s\n' "$label" >&2
    failed=$((failed + 1))
  fi
}

config_accepts() {
  local var="$1" value="$2"
  env "$var=$value" bash -c 'source "$1" >/dev/null 2>&1; printf "%s" "${!2}"' _ "$config" "$var" >/dev/null
}

config_rejects() {
  local var="$1" value="$2"
  if env "$var=$value" bash -c 'source "$1" >/dev/null 2>&1' _ "$config" >/dev/null 2>&1; then
    return 1
  fi
  return 0
}

# Defaults and valid overrides.
check_ok "default PROMPT_CACHE_GIB=2" bash -c '[[ "$(bash -c "source \"$1\" >/dev/null 2>&1; printf %s \"\$PROMPT_CACHE_GIB\"" _ "$2")" == "2" ]]' _ "$config" "$config"
check_ok "default THINKING_BUDGET=0" bash -c '[[ "$(bash -c "source \"$1\" >/dev/null 2>&1; printf %s \"\$THINKING_BUDGET\"" _ "$2")" == "0" ]]' _ "$config" "$config"
check_ok "PROMPT_CACHE_GIB=0.5 accepted" config_accepts PROMPT_CACHE_GIB 0.5
check_ok "PROMPT_CACHE_GIB=2 accepted" config_accepts PROMPT_CACHE_GIB 2
check_ok "THINKING_BUDGET=4096 accepted" config_accepts THINKING_BUDGET 4096
check_ok "THINKING_BUDGET=010 normalized to 10" bash -c '[[ "$(THINKING_BUDGET=010 bash -c "source \"$1\" >/dev/null 2>&1; printf %s \"\$THINKING_BUDGET\"" _ "$2")" == "10" ]]' _ "$config" "$config"

# Prompt-cache range and 0.5 GiB step.
for bad in 0 0.4 8.5 2.25 abc -1; do
  check_ok "PROMPT_CACHE_GIB=$bad rejected" config_rejects PROMPT_CACHE_GIB "$bad"
done

# Thinking-budget range and bash-64-bit wrap fixtures.
for bad in -1 abc 1048577 18446744073709551616 18446744073709551621; do
  check_ok "THINKING_BUDGET=$bad rejected" config_rejects THINKING_BUDGET "$bad"
done

# start.sh must pass --prompt-cache-gib from config and never enable --prompt-cache-over-cap.
if grep -Fq -- '--prompt-cache-gib "$PROMPT_CACHE_GIB"' "$start_sh"; then
  check_ok "start.sh forwards --prompt-cache-gib" true
else
  check_ok "start.sh forwards --prompt-cache-gib" false
fi
if grep -Fq -- '--prompt-cache-over-cap' "$start_sh"; then
  check_ok "start.sh leaves --prompt-cache-over-cap unset" false
else
  check_ok "start.sh leaves --prompt-cache-over-cap unset" true
fi
if grep -Fq -- 'TF_SHUTDOWN_DRAIN_SECONDS' "$start_sh"; then
  check_ok "start.sh forwards TF_SHUTDOWN_DRAIN_SECONDS" true
else
  check_ok "start.sh forwards TF_SHUTDOWN_DRAIN_SECONDS" false
fi

printf 'SUMMARY passed=%d failed=%d skipped=%d\n' "$passed" "$failed" "$skipped"
if (( failed > 0 )); then
  printf 'FAIL test-config-budget: %d assertion(s) failed\n' "$failed" >&2
  exit 2
fi
printf 'PASS test-config-budget\n'
exit 0
