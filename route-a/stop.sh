#!/usr/bin/env bash
# -----------------------------------------------------------------------------
# stop.sh — drain rank 0, then stop and remove the 1214 rank containers on all
# four Sparks.
#
# Drain (rank 0 only — the API listens on rank 0; workers never get a signal):
#   1. Only the local rank 0 container is inspected/signalled. If it is running
#      and GET /v1/capabilities advertises lifecycle.graceful_drain=true, the
#      script sends `docker kill -s SIGUSR1` to rank 0. It then waits until
#      /health reports status=draining AND /metrics
#      requests_running + requests_waiting + prompt_disk_pending_saves +
#      prompt_disk_pending_loads are 0 for DRAIN_STABLE_READS consecutive reads
#      (~1s apart), so in-flight requests AND asynchronous snapshot saves/loads
#      finish before `docker stop`.
#      If graceful_drain=true but /metrics lacks either pending metric, a clear
#      WARN is logged and the script falls back to waiting only
#      requests_running+requests_waiting (set DRAIN_REQUIRE_PENDING_METRICS=1 to
#      fail closed instead).
#   2. On an older engine (no graceful_drain) the script never sends SIGUSR1;
#      it falls back to polling running+waiting == 0 for
#      DRAIN_FALLBACK_STABLE_SECONDS (default 15s) and warns that new requests
#      cannot be refused during that window.
#   3. On timeout the script exits non-zero and stops NO container. Re-run with
#      FORCE=1 to skip draining and use the old stop path (a warning is printed).
#
# Stop: each rank gets STOP_TIMEOUT seconds via `docker stop`. Both the docker
# stop return code and the container state (State.Status=exited, Running=false,
# ExitCode) are checked; `docker rm -f` runs only after the container is
# confirmed exited. The log is saved (gzipped) before removal under LOG_DIR
# here and /root/route-a-1214/logs on each worker; the newest LOG_KEEP logs per
# rank are kept.
#
# Usage: ./stop.sh
#   DRY_RUN=1 ./stop.sh        print what would be drained/stopped; no changes
#   DRAIN_TIMEOUT=900          seconds to wait for the drain (default 900)
#   FORCE=1 ./stop.sh          skip drain (old path) and warn
#   STOP_TIMEOUT=30            seconds before docker stop kills a rank
#
# Keep DRAIN_TIMEOUT + STOP_TIMEOUT below the unit's TimeoutStopSec (960s).
# systemd calls this script as ExecStop; a manual invocation also takes
# state/recovery.lock so it cannot race the recovery controller, and records
# state/maintenance.until so the controller does not restart the stack while
# an operator is stopping it (INVOCATION_ID/RECOVERY_LOCK_HELD skip this).
#
# Exits 1 when drain times out, a rank could not be stopped, or a Spark's
# containers could not be listed, so callers do not assume GPU memory was freed.
# -----------------------------------------------------------------------------
set -euo pipefail
cd "$(dirname "$(readlink -f "$0")")"
source ./scripts/config.sh
source ./scripts/nodes.sh

readonly DEFAULT_STOP_TIMEOUT_SECONDS=30
readonly DEFAULT_DRAIN_TIMEOUT_SECONDS=900
readonly DEFAULT_DRAIN_POLL_SECONDS=1
readonly DEFAULT_DRAIN_STABLE_READS=2
readonly DEFAULT_DRAIN_FALLBACK_SECONDS=15
readonly DEFAULT_MAINTENANCE_SECONDS=1800
readonly HEALTH_CHECK_TIMEOUT_SECONDS=3
readonly API_KEY_FILE="${STOP_API_KEY_FILE:-/run/dsv41-flash/api-key}"

STOP_TIMEOUT="${STOP_TIMEOUT:-$DEFAULT_STOP_TIMEOUT_SECONDS}"
DRAIN_TIMEOUT="${DRAIN_TIMEOUT:-$DEFAULT_DRAIN_TIMEOUT_SECONDS}"
DRAIN_POLL_INTERVAL="${DRAIN_POLL_INTERVAL:-$DEFAULT_DRAIN_POLL_SECONDS}"
DRAIN_STABLE_READS="${DRAIN_STABLE_READS:-$DEFAULT_DRAIN_STABLE_READS}"
DRAIN_FALLBACK_STABLE_SECONDS="${DRAIN_FALLBACK_STABLE_SECONDS:-$DEFAULT_DRAIN_FALLBACK_SECONDS}"
DRAIN_REQUIRE_PENDING_METRICS="${DRAIN_REQUIRE_PENDING_METRICS:-0}"
FORCE="${FORCE:-0}"
MAINTENANCE_SECONDS="${MAINTENANCE_SECONDS:-$DEFAULT_MAINTENANCE_SECONDS}"

[[ "$STOP_TIMEOUT" =~ ^[0-9]+$ ]] || die "STOP_TIMEOUT must be a non-negative integer, not $STOP_TIMEOUT"
[[ "$DRAIN_TIMEOUT" =~ ^[0-9]+$ ]] || die "DRAIN_TIMEOUT must be a non-negative integer, not $DRAIN_TIMEOUT"
[[ "$DRAIN_POLL_INTERVAL" =~ ^[0-9]+$ ]] || die "DRAIN_POLL_INTERVAL must be a non-negative integer, not $DRAIN_POLL_INTERVAL"
[[ "$DRAIN_STABLE_READS" =~ ^[1-9][0-9]*$ ]] || die "DRAIN_STABLE_READS must be a positive integer, not $DRAIN_STABLE_READS"
[[ "$DRAIN_FALLBACK_STABLE_SECONDS" =~ ^[0-9]+$ ]] || die "DRAIN_FALLBACK_STABLE_SECONDS must be a non-negative integer, not $DRAIN_FALLBACK_STABLE_SECONDS"
[[ "$DRAIN_REQUIRE_PENDING_METRICS" =~ ^[01]$ ]] || die "DRAIN_REQUIRE_PENDING_METRICS must be 0 or 1, not $DRAIN_REQUIRE_PENDING_METRICS"
[[ "$FORCE" =~ ^[01]$ ]] || die "FORCE must be 0 or 1, not $FORCE"
[[ "$MAINTENANCE_SECONDS" =~ ^[0-9]+$ ]] || die "MAINTENANCE_SECONDS must be a non-negative integer, not $MAINTENANCE_SECONDS"

# Container presence flags, filled by collect_container_state.
UNKNOWN_SPARKS=0
HERE_CONTAINER=0
ANY_WORKER_CONTAINER=0
declare -a THERE_CONTAINER=()

# Shutdown/reboot detection: during system shutdown the workers may already be
# offline while ExecStop still drains/stops rank0. In that window unreachable
# workers degrade to WARN and exit 0; manual stop remains fail-closed (exit 1).
SHUTDOWN_DETECTION="${STOP_SHUTDOWN_MODE:-auto}"
SHUTDOWN_MODE=0
SHUTDOWN_UNKNOWN_SPARKS=0
SHUTDOWN_DEGRADED_WORKERS=0

# Manual-invocation lock and maintenance marker state.
MANUAL_MODE=0
LOCK_KIND=""
LOCK_FILE=""
STOP_ATTEMPTED=0
SERVICE_KEY=""


# Detect whether this stop runs inside a system shutdown/reboot/reboot-pending.
# Note: /run/systemd/shutdown exists even while the system is running, so only
# is-system-running=stopping/offline, a shutdown-target job, or the scheduled
# shutdown marker file count as evidence. STOP_SHUTDOWN_MODE=0/1 forces it.
detect_shutdown_mode() {
  local sys_state="" jobs=""

  case "$SHUTDOWN_DETECTION" in
    1) SHUTDOWN_MODE=1; return 0 ;;
    0) SHUTDOWN_MODE=0; return 0 ;;
    auto|"") ;;
    *) SHUTDOWN_MODE=0; return 0 ;;
  esac
  SHUTDOWN_MODE=0
  if command -v systemctl >/dev/null 2>&1; then
    sys_state="$(systemctl is-system-running 2>/dev/null || true)"
    case "$sys_state" in
      stopping|offline)
        SHUTDOWN_MODE=1
        return 0
        ;;
    esac
    jobs="$(systemctl list-jobs --no-legend --no-pager 2>/dev/null || true)"
    if printf '%s\n' "$jobs" | grep -qE '(reboot|poweroff|halt|kexec|shutdown)\.target'; then
      SHUTDOWN_MODE=1
      return 0
    fi
  fi
  if [[ -f /run/systemd/shutdown/scheduled ]]; then
    SHUTDOWN_MODE=1
  fi
  return 0
}

# URL host for the loopback API (IPv6 hosts get brackets).
api_host() {
  local host="$HOST"

  [[ "$host" == "0.0.0.0" || "$host" == "::" ]] && host="127.0.0.1"
  [[ "$host" != *:* ]] || host="[$host]"
  printf '%s\n' "$host"
}

# Read the API key into SERVICE_KEY without printing it. Returns 1 when unreadable.
read_api_key() {
  local value

  [[ -r "$API_KEY_FILE" ]] || return 1
  value="$(cat "$API_KEY_FILE" 2>/dev/null)" || return 1
  [[ -n "$value" ]] || return 1
  SERVICE_KEY="$value"
  return 0
}

# GET a URL and split the reply into HTTP_CODE and HTTP_BODY.
# Args: $1 — URL; $2 — 1 to add the Bearer key when readable, else 0.
http_get() {
  local url="${1:?url required}"
  local with_auth="${2:-0}"
  local response
  local -a headers=()

  if (( with_auth )); then
    read_api_key || true
    [[ -z "$SERVICE_KEY" ]] || headers=(-H "Authorization: Bearer $SERVICE_KEY")
  fi
  if ! response="$(curl -s --max-time "$HEALTH_CHECK_TIMEOUT_SECONDS" -w '\n%{http_code}' "${headers[@]}" "$url" 2>/dev/null)"; then
    HTTP_CODE="000"
    HTTP_BODY=""
    return 1
  fi
  HTTP_CODE="${response##*$'\n'}"
  HTTP_BODY="${response%$'\n'*}"
  [[ -n "$HTTP_CODE" ]] || HTTP_CODE="000"
  return 0
}

# Read /metrics and print requests_running + requests_waiting, or "?" if unreadable.
read_open_requests() {
  local base busy

  base="http://$(api_host):$PORT"
  if http_get "$base/metrics" 0 && [[ "$HTTP_CODE" == "200" ]]; then
    busy="$(printf '%s\n' "$HTTP_BODY" | awk '
      $1 == "tensorfold:requests_running" || $1 == "requests_running" { running = $2 }
      $1 == "tensorfold:requests_waiting" || $1 == "requests_waiting" { waiting = $2 }
      $1 == "tensorfold:num_requests_running" || $1 == "num_requests_running" { if (running == "") running = $2 }
      $1 == "tensorfold:num_requests_waiting" || $1 == "num_requests_waiting" { if (waiting == "") waiting = $2 }
      END {
        if (running !~ /^[0-9]+$/ || waiting !~ /^[0-9]+$/) exit 1
        print running + waiting
      }' 2>/dev/null)" || busy=""
    if [[ "$busy" =~ ^[0-9]+$ ]]; then
      printf '%s\n' "$busy"
      return 0
    fi
  fi
  # Older engines without metrics-open: fall back to /health's live.connections.
  if http_get "$base/health" 0 && [[ "$HTTP_CODE" == "200" ]]; then
    busy="$(printf '%s\n' "$HTTP_BODY" | sed -n 's/.*"connections"[[:space:]]*:[[:space:]]*\([0-9][0-9]*\).*/\1/p' | head -n1)"
    if [[ "$busy" =~ ^[0-9]+$ ]]; then
      printf '%s\n' "$busy"
      return 0
    fi
  fi
  printf '?\n'
}

# Read /metrics for the drain loop: prints "running waiting pending_saves pending_loads".
# pending_saves/pending_loads are "?" when the engine does not expose them.
# Prints "? ? ? ?" when /metrics is unreadable or running/waiting are missing.
read_drain_metrics() {
  local base parsed r1 r2 r3 r4

  base="http://$(api_host):$PORT"
  if ! http_get "$base/metrics" 0 || [[ "$HTTP_CODE" != "200" ]]; then
    printf '? ? ? ?\n'
    return 0
  fi
  parsed="$(printf '%s\n' "$HTTP_BODY" | awk '
    $1 == "tensorfold:requests_running" || $1 == "requests_running" ||
      $1 == "tensorfold:num_requests_running" || $1 == "num_requests_running" { running = $2 }
    $1 == "tensorfold:requests_waiting" || $1 == "requests_waiting" ||
      $1 == "tensorfold:num_requests_waiting" || $1 == "num_requests_waiting" { waiting = $2 }
    $1 == "tensorfold:prompt_disk_pending_saves" || $1 == "prompt_disk_pending_saves" {
      saves = $2; have_saves = 1
    }
    $1 == "tensorfold:prompt_disk_pending_loads" || $1 == "prompt_disk_pending_loads" {
      loads = $2; have_loads = 1
    }
    END {
      if (running !~ /^[0-9]+$/ || waiting !~ /^[0-9]+$/) exit 1
      if (have_saves && saves !~ /^[0-9]+$/) exit 1
      if (have_loads && loads !~ /^[0-9]+$/) exit 1
      printf "%s %s %s %s\n", running, waiting, (have_saves ? saves : "?"), (have_loads ? loads : "?")
    }' 2>/dev/null)" || parsed=""
  if read -r r1 r2 r3 r4 <<<"$parsed"; then
    if [[ "$r1" =~ ^[0-9]+$ && "$r2" =~ ^[0-9]+$ ]] &&
      [[ "$r3" == "?" || "$r3" =~ ^[0-9]+$ ]] &&
      [[ "$r4" == "?" || "$r4" =~ ^[0-9]+$ ]]; then
      printf '%s %s %s %s\n' "$r1" "$r2" "$r3" "$r4"
      return 0
    fi
  fi
  printf '? ? ? ?\n'
  return 0
}

# Read /health status ("ok", "draining", ...), or "?" when unreadable.
read_health_status() {
  local base status

  base="http://$(api_host):$PORT"
  if ! http_get "$base/health" 0 || [[ "$HTTP_CODE" != "200" ]]; then
    printf '?\n'
    return 0
  fi
  status="$(printf '%s\n' "$HTTP_BODY" | sed -n 's/.*"status"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' | head -n1)"
  printf '%s\n' "${status:-?}"
}

# True when GET /v1/capabilities reports lifecycle.graceful_drain == true.
engine_graceful_drain() {
  local base

  base="http://$(api_host):$PORT"
  http_get "$base/v1/capabilities" 1 || return 1
  [[ "$HTTP_CODE" == "200" ]] || return 1
  grep -Eq '"graceful_drain"[[:space:]]*:[[:space:]]*true' <<<"$HTTP_BODY"
}

# List local containers and set HERE_CONTAINER.
collect_local_container() {
  local names

  if names="$(docker ps -a --format '{{.Names}}')"; then
    grep -qxF -- "$CONTAINER_NAME" <<<"$names" && HERE_CONTAINER=1
  else
    warn "cannot list the containers here (docker ps failed): rank 0 was left alone"
    UNKNOWN_SPARKS=1
  fi
  return 0
}

# List containers on one worker and record whether this service's container is present.
# Args: $1 — worker index.
collect_worker_container() {
  local index="${1:?worker index required}"
  local names

  THERE_CONTAINER[index]=0
  if ! worker "$index" true 2>/dev/null; then
    if (( SHUTDOWN_MODE )); then
      SHUTDOWN_UNKNOWN_SPARKS=$((SHUTDOWN_UNKNOWN_SPARKS + 1))
      warn "shutdown/reboot in progress: worker ($(worker_host "$index")) unreachable over ssh: rank $index left alone (degraded WARN)"
    else
      warn "cannot reach the worker ($(worker_host "$index")) over ssh: rank $index was left alone"
      UNKNOWN_SPARKS=1
    fi
  elif ! names="$(worker "$index" "docker ps -a --format '{{.Names}}'")"; then
    if (( SHUTDOWN_MODE )); then
      SHUTDOWN_UNKNOWN_SPARKS=$((SHUTDOWN_UNKNOWN_SPARKS + 1))
      warn "shutdown/reboot in progress: cannot list containers on worker ($(worker_host "$index")): rank $index left alone (degraded WARN)"
    else
      warn "cannot list the containers on the worker ($(worker_host "$index")): rank $index was left alone"
      UNKNOWN_SPARKS=1
    fi
  elif grep -qxF -- "$CONTAINER_NAME" <<<"$names"; then
    THERE_CONTAINER[index]=1
    ANY_WORKER_CONTAINER=1
  fi
  return 0
}

# Print the human-readable location list for the stop message.
# Args: $1 — worker list; $2 — worker count.
format_stop_location() {
  local workers="${1:?workers required}"
  local worker_count="${2:?count required}"
  local where index

  if (( worker_count <= 1 )); then
    where="on both Sparks"
    (( ANY_WORKER_CONTAINER )) || where="here"
    (( HERE_CONTAINER )) || where="on the worker"
    printf '%s\n' "$where"
    return 0
  fi
  # Use if (not &&): a last false test would become the substitution status under set -e.
  where="$(if (( HERE_CONTAINER )); then echo "here"; fi; for index in $workers; do if (( THERE_CONTAINER[index] )); then echo "on $(worker_host "$index")"; fi; done)"
  paste -sd, <<<"$where" | sed 's/,/, /g'
}

# Warn about open requests when the local rank is running and /metrics is readable.
warn_open_requests() {
  local busy

  [[ "$(docker inspect -f '{{.State.Running}}' "$CONTAINER_NAME" 2>/dev/null)" == "true" ]] || return 0
  busy="$(read_open_requests)"
  if [[ "$busy" == "?" ]]; then
    warn "could not read running+waiting requests from /metrics: any in flight will be cut off"
  elif (( busy > 0 )); then
    warn "$busy request(s) open (running or waiting) will be cut off"
  fi
  return 0
}

# Drain rank 0 before stopping. Only the local container is ever signalled.
# Returns 0 when drained, 1 on timeout/signal failure (nothing has been stopped).
drain_local_rank() {
  local mode="legacy"
  local drain_start now status busy stable=0 zero_since=0 elapsed
  local container_running req_running req_waiting req_saves req_loads
  local pending_state="missing" pending_missing_warned=0 idle_sum metrics_line

  if engine_graceful_drain; then
    mode="graceful"
    if ! docker kill -s SIGUSR1 "$CONTAINER_NAME" >/dev/null 2>&1; then
      container_running="$(docker inspect -f '{{.State.Running}}' "$CONTAINER_NAME" 2>/dev/null || true)"
      if [[ "$container_running" == "true" ]]; then
        echo "FAIL: docker kill -s SIGUSR1 failed while rank 0 still runs; nothing stopped (use FORCE=1 to stop without draining)" >&2
        return 1
      fi
      warn "rank 0 stopped while sending SIGUSR1; skipping drain wait"
      return 0
    fi
    log "Sent SIGUSR1 to rank 0 ($CONTAINER_NAME); waiting for /health=draining and requests_running+requests_waiting+prompt_disk_pending_saves+prompt_disk_pending_loads=0 (up to ${DRAIN_TIMEOUT}s)"
  else
    warn "engine does not advertise lifecycle.graceful_drain=true: legacy drain polls running+waiting==0 for ${DRAIN_FALLBACK_STABLE_SECONDS}s; new requests cannot be refused during this window"
  fi

  drain_start="$(date +%s)"
  while :; do
    now="$(date +%s)"
    status="$(read_health_status)"
    if [[ "$mode" == "graceful" ]]; then
      metrics_line="$(read_drain_metrics)"
      read -r req_running req_waiting req_saves req_loads <<<"$metrics_line" || true
      if [[ "$req_running" =~ ^[0-9]+$ && "$req_waiting" =~ ^[0-9]+$ ]]; then
        if [[ "$req_saves" =~ ^[0-9]+$ && "$req_loads" =~ ^[0-9]+$ ]]; then
          pending_state="reported"
          idle_sum=$(( req_running + req_waiting + req_saves + req_loads ))
        else
          pending_state="missing"
          if (( pending_missing_warned == 0 )); then
            pending_missing_warned=1
            if [[ "$DRAIN_REQUIRE_PENDING_METRICS" == "1" ]]; then
              echo "FAIL: graceful_drain=true but /metrics lacks tensorfold:prompt_disk_pending_saves/prompt_disk_pending_loads (pending_saves=${req_saves}, pending_loads=${req_loads}; DRAIN_REQUIRE_PENDING_METRICS=1); no container was stopped" >&2
              return 1
            fi
            warn "graceful_drain=true but /metrics lacks tensorfold:prompt_disk_pending_saves/prompt_disk_pending_loads (pending_saves=${req_saves}, pending_loads=${req_loads}); falling back to requests_running+requests_waiting only (pending snapshot saves cannot be verified; set DRAIN_REQUIRE_PENDING_METRICS=1 to fail closed)"
            log "DRAIN_WARN pending_metrics_missing; fallback=running+waiting"
          fi
          idle_sum=$(( req_running + req_waiting ))
        fi
      else
        idle_sum=-1
      fi
      if (( idle_sum == 0 )); then
        if [[ "$status" == "draining" ]]; then
          stable=$((stable + 1))
        else
          stable=0
        fi
        if (( stable >= DRAIN_STABLE_READS )); then
          elapsed=$(( $(date +%s) - drain_start ))
          log "Drain complete in ${elapsed}s: /health status=draining, requests_running=${req_running} requests_waiting=${req_waiting} prompt_disk_pending_saves=${req_saves} prompt_disk_pending_loads=${req_loads} pending_metrics=${pending_state} (${DRAIN_STABLE_READS} consecutive reads)"
          return 0
        fi
      else
        stable=0
      fi
    else
      busy="$(read_open_requests)"
      if [[ "$busy" =~ ^[0-9]+$ ]] && (( busy == 0 )); then
        if (( zero_since == 0 )); then
          zero_since="$now"
        fi
        stable=$((stable + 1))
        if (( stable >= 2 && now - zero_since >= DRAIN_FALLBACK_STABLE_SECONDS )); then
          elapsed=$(( now - drain_start ))
          log "Legacy drain complete in ${elapsed}s: running+waiting=0 (new requests were not blocked)"
          return 0
        fi
      else
        stable=0
        zero_since=0
      fi
    fi

    container_running="$(docker inspect -f '{{.State.Running}}' "$CONTAINER_NAME" 2>/dev/null || true)"
    if [[ "$container_running" != "true" ]]; then
      warn "rank 0 container stopped during drain; continuing to stop"
      return 0
    fi
    if (( now - drain_start >= DRAIN_TIMEOUT )); then
      if [[ "$mode" == "graceful" ]]; then
        echo "FAIL: drain timed out after ${DRAIN_TIMEOUT}s (health=${status}, requests_running=${req_running:-?} requests_waiting=${req_waiting:-?} prompt_disk_pending_saves=${req_saves:-?} prompt_disk_pending_loads=${req_loads:-?} pending_metrics=${pending_state}); no container was stopped. Re-run with FORCE=1 to stop without draining." >&2
      else
        echo "FAIL: drain timed out after ${DRAIN_TIMEOUT}s (health=${status}, running+waiting=${busy}); no container was stopped. Re-run with FORCE=1 to stop without draining." >&2
      fi
      return 1
    fi
    sleep "$DRAIN_POLL_INTERVAL"
  done
}

# Read "status running exitcode" for the local container, or empty on failure.
local_container_state() {
  docker inspect -f '{{.State.Status}} {{.State.Running}} {{.State.ExitCode}}' "$CONTAINER_NAME" 2>/dev/null || true
}

# Save rank 0's log (best effort; used before removal and on stop failure).
save_local_log() {
  local saved_log

  saved_log="$(save_log "$LOG_DIR" 0 "$CONTAINER_NAME" "$LOG_KEEP")" || {
    warn "could not save rank 0's log to $LOG_DIR"
    return 0
  }
  [[ -z "$saved_log" ]] || log "Saved rank 0's log: $saved_log"
  return 0
}

# Stop, verify exited, save log, and only then remove rank 0's local container.
stop_local_rank() {
  local stop_rc=0 pre_state state status running exit_code stop_start stop_elapsed=0

  pre_state="$(local_container_state)"
  if [[ "$pre_state" == "exited false "* ]]; then
    log "rank 0 container was already exited; skipping docker stop"
    state="$pre_state"
  else
    stop_start="$(date +%s)"
    docker stop -t "$STOP_TIMEOUT" "$CONTAINER_NAME" >/dev/null 2>&1 || stop_rc=$?
    if (( stop_rc != 0 )); then
      warn "docker stop failed for rank 0 (exit $stop_rc); leaving $CONTAINER_NAME in place"
      save_local_log
      return 1
    fi
    stop_elapsed=$(( $(date +%s) - stop_start ))
    state="$(local_container_state)"
  fi
  read -r status running exit_code <<<"$state" || true
  if [[ "${status:-}" != "exited" || "${running:-}" != "false" ]]; then
    warn "rank 0 container did not reach exited (state: ${state:-unknown}); not removing it"
    save_local_log
    return 1
  fi
  if [[ "${exit_code:-0}" != "0" ]]; then
    if [[ "${exit_code:-0}" == "137" ]]; then
      echo "FAIL: rank 0 container exited with code 137 (SIGKILL: drain window exceeded docker stop -t $STOP_TIMEOUT); leaving $CONTAINER_NAME in place for inspection" >&2
    else
      echo "FAIL: rank 0 container exited with code ${exit_code:-?}; leaving $CONTAINER_NAME in place for inspection" >&2
    fi
    save_local_log
    return 1
  fi
  save_local_log
  if ! docker rm -f "$CONTAINER_NAME" >/dev/null 2>&1; then
    warn "rank 0 exited but docker rm failed; leaving $CONTAINER_NAME in place"
    return 1
  fi
  log "Stopped and removed rank 0 here in ${stop_elapsed}s (exit_code=${exit_code:-0})"
  return 0
}

# Read "status running exitcode" for rank $1 on its worker, or empty on failure.
worker_container_state() {
  local index="${1:?worker index required}"

  worker "$index" "docker inspect -f '{{.State.Status}} {{.State.Running}} {{.State.ExitCode}}' '$CONTAINER_NAME'" 2>/dev/null || true
}

# Stop, verify exited, save log, and only then remove rank $1's container on its worker.
stop_worker_rank() {
  local index="${1:?worker index required}"
  local host stop_rc=0 state status running exit_code saved_log stop_start stop_elapsed=0

  host="$(worker_host "$index")"
  stop_start="$(date +%s)"
  worker "$index" "docker stop -t $STOP_TIMEOUT '$CONTAINER_NAME' >/dev/null 2>&1" || stop_rc=$?
  if (( stop_rc != 0 )); then
    if (( SHUTDOWN_MODE )) && ! worker "$index" true 2>/dev/null; then
      SHUTDOWN_DEGRADED_WORKERS=$((SHUTDOWN_DEGRADED_WORKERS + 1))
      warn "shutdown/reboot in progress: worker $host unreachable during docker stop; rank $index left to shutdown (degraded WARN)"
      return 0
    fi
    warn "docker stop failed for rank $index on $host (exit $stop_rc); leaving $CONTAINER_NAME in place"
    saved_log="$(worker_save_log "$index")" || warn "could not save rank $index's log on $host"
    return 1
  fi
  stop_elapsed=$(( $(date +%s) - stop_start ))
  state="$(worker_container_state "$index")"
  read -r status running exit_code <<<"$state" || true
  if [[ "${status:-}" != "exited" || "${running:-}" != "false" ]]; then
    if (( SHUTDOWN_MODE )) && ! worker "$index" true 2>/dev/null; then
      SHUTDOWN_DEGRADED_WORKERS=$((SHUTDOWN_DEGRADED_WORKERS + 1))
      warn "shutdown/reboot in progress: worker $host unreachable after docker stop; rank $index state unknown (degraded WARN)"
      return 0
    fi
    warn "rank $index container did not reach exited on $host (state: ${state:-unknown}); not removing it"
    saved_log="$(worker_save_log "$index")" || warn "could not save rank $index's log on $host"
    return 1
  fi
  if [[ "${exit_code:-0}" != "0" ]]; then
    if [[ "${exit_code:-0}" == "137" ]]; then
      # Workers run tf-dsv41-lanes as PID 1, which may be SIGKILLed by docker stop's -t timeout or have been killed
      # externally before this stop; either way the container is exited and must not block stopping the rest of the
      # stack (a recovery restart cannot leave a 137 corpse behind and fail the whole ExecStop).
      warn "rank $index container exited with code 137 (SIGKILL) on $host; treating as stopped and removing (worker PID1 may lack a SIGTERM handler or was already killed)"
    else
      echo "FAIL: rank $index container exited with code ${exit_code:-?} on $host; leaving it in place for inspection" >&2
      saved_log="$(worker_save_log "$index")" || warn "could not save rank $index's log on $host"
      return 1
    fi
  fi
  saved_log="$(worker_save_log "$index")" || warn "could not save rank $index's log on $host"
  if ! worker "$index" "docker rm -f '$CONTAINER_NAME' >/dev/null" 2>/dev/null; then
    warn "rank $index exited but docker rm failed on $host; leaving it in place"
    return 1
  fi
  log "Stopped and removed rank $index on $host in ${stop_elapsed}s (exit_code=${exit_code:-0})${saved_log:+; its log there: $saved_log}"
  return 0
}

# Print the dry-run plan and exit.
# Args: $1 — worker list; $2 — worker count; $3 — location string.
print_dry_run_plan() {
  local workers="${1:?workers required}"
  local worker_count="${2:?count required}"
  local where="${3:?location required}"
  local index

  log "DRY_RUN=1: would drain rank 0 (DRAIN_TIMEOUT=${DRAIN_TIMEOUT}s) and stop/remove $CONTAINER_NAME $where (up to ${STOP_TIMEOUT}s); nothing is stopped"
  if (( HERE_CONTAINER )); then
    if [[ "$FORCE" == "1" ]]; then
      printf '[dry-run] rank 0 here:\n  FORCE=1: skip drain (SIGUSR1 would NOT be sent); docker stop -t %s %s; (log saved to %s); docker rm -f %s\n' \
        "$STOP_TIMEOUT" "$CONTAINER_NAME" "$LOG_DIR" "$CONTAINER_NAME"
    else
      printf '[dry-run] rank 0 here:\n  if /v1/capabilities graceful_drain=true: docker kill -s SIGUSR1 %s; poll /health=draining and /metrics requests_running+requests_waiting+prompt_disk_pending_saves+prompt_disk_pending_loads=0 for %s read(s) up to %ss (missing pending metrics -> WARN fallback unless DRAIN_REQUIRE_PENDING_METRICS=1; else legacy poll for %ss + WARN); timeout stops nothing\n  docker stop -t %s %s; (log saved to %s); docker rm -f %s\n' \
        "$CONTAINER_NAME" "$DRAIN_STABLE_READS" "$DRAIN_TIMEOUT" "$DRAIN_FALLBACK_STABLE_SECONDS" "$STOP_TIMEOUT" "$CONTAINER_NAME" "$LOG_DIR" "$CONTAINER_NAME"
    fi
  fi
  for index in $workers; do
    if (( THERE_CONTAINER[index] )); then
      printf '[dry-run] rank %s on %s:\n  docker stop -t %s %s; (log saved under /root/route-a-1214/logs there); docker rm -f %s (no SIGUSR1 to workers)\n' \
        "$index" "$(worker_host "$index")" "$STOP_TIMEOUT" "$CONTAINER_NAME" "$CONTAINER_NAME"
    fi
  done
  (( UNKNOWN_SPARKS == 0 )) || exit 1
  exit 0
}

# Take state/recovery.lock for a manual stop. Returns 1 when busy.
acquire_manual_lock() {
  local state_dir="$STATE_DIR"

  mkdir -p "$state_dir" 2>/dev/null || true
  LOCK_FILE="$state_dir/recovery.lock"
  if command -v flock >/dev/null 2>&1; then
    exec 9>>"$LOCK_FILE"
    if ! flock -n 9; then
      exec 9>&-
      return 1
    fi
    LOCK_KIND="flock"
    return 0
  fi
  # Portable fallback for hosts without flock(1) (e.g. Git Bash test hosts).
  if ! mkdir "$LOCK_FILE.d" 2>/dev/null; then
    return 1
  fi
  LOCK_KIND="mkdir"
  return 0
}

# Release the manual lock taken by acquire_manual_lock.
release_manual_lock() {
  case "$LOCK_KIND" in
    flock) exec 9>&- ;;
    mkdir) rmdir "$LOCK_FILE.d" 2>/dev/null || true ;;
  esac
  LOCK_KIND=""
}

# Record state/maintenance.until so the recovery controller observes instead of restarting.
write_maintenance_marker() {
  local until_file="$STATE_DIR/maintenance.until"
  local until_epoch tmp

  mkdir -p "$STATE_DIR" 2>/dev/null || return 0
  until_epoch=$(( $(date +%s) + MAINTENANCE_SECONDS ))
  tmp="$(mktemp "$STATE_DIR/.maintenance.until.XXXXXX" 2>/dev/null)" || return 0
  if printf '%s\n' "$until_epoch" >"$tmp" && mv -f "$tmp" "$until_file"; then
    log "Manual stop: recovery controller observe-only until epoch ${until_epoch} (${MAINTENANCE_SECONDS}s)"
  else
    rm -f "$tmp" 2>/dev/null || true
  fi
  return 0
}

# Cleanup trap: record maintenance after a manual stop that reached the stop phase,
# then release the lock.
cleanup_on_exit() {
  local rc=$?

  if (( MANUAL_MODE )); then
    if (( STOP_ATTEMPTED == 1 )); then
      write_maintenance_marker
    fi
    release_manual_lock
  fi
  return "$rc"
}

# Entry point.
main() {
  local workers worker_count where index worker_pid failed=0
  local -a worker_pids=()
  local running_here=""

  detect_shutdown_mode
  collect_local_container
  workers="$(configured_workers)"
  worker_count="$(wc -w <<<"$workers")"
  [[ -n "$workers" ]] || warn "WORKER is not set (scripts/local.sh): rank 1 was left alone"
  for index in $workers; do
    collect_worker_container "$index"
  done

  if (( HERE_CONTAINER == 0 && ANY_WORKER_CONTAINER == 0 )); then
    if (( SHUTDOWN_MODE && SHUTDOWN_UNKNOWN_SPARKS > 0 )); then
      log "shutdown/reboot in progress: no local container; ${SHUTDOWN_UNKNOWN_SPARKS} worker(s) unreachable over ssh (degraded WARN); nothing to stop here"
      printf 'WARN: shutdown/reboot in progress; nothing to stop here (unknown_workers=%s)\n' "$SHUTDOWN_UNKNOWN_SPARKS"
      exit 0
    fi
    (( UNKNOWN_SPARKS == 0 )) || die "No container named $CONTAINER_NAME on the Sparks it could check; one it could not check may still run one"
    if (( worker_count <= 1 )); then
      log "No container named $CONTAINER_NAME on either Spark: nothing to stop"
    else
      log "No container named $CONTAINER_NAME on any Spark: nothing to stop"
    fi
    printf 'PASS: nothing to stop\n'
    exit 0
  fi

  where="$(format_stop_location "$workers" "$worker_count")"
  # The warning says open requests "will be cut off", which is only true for FORCE=1 or
  # legacy engines; graceful drain waits for them instead, so skip the misleading warning there.
  if [[ "${FORCE:-0}" == "1" ]] || ! engine_graceful_drain; then
    warn_open_requests
  fi
  if [[ "${DRY_RUN:-0}" == 1 ]]; then
    print_dry_run_plan "$workers" "$worker_count" "$where"
  fi

  # A manual invocation (not systemd ExecStop, not called by rollback/controller) takes
  # the shared lock and marks maintenance so the recovery controller will not fight it.
  if [[ -z "${INVOCATION_ID:-}" && "${RECOVERY_LOCK_HELD:-0}" != "1" ]]; then
    if ! acquire_manual_lock; then
      warn "recovery controller is busy (state/recovery.lock); busy-skip: retry shortly"
      printf 'WARN: stop busy-skip (recovery lock held); nothing stopped\n'
      exit 0
    fi
    MANUAL_MODE=1
    trap cleanup_on_exit EXIT
  fi

  if (( HERE_CONTAINER )); then
    running_here="$(docker inspect -f '{{.State.Running}}' "$CONTAINER_NAME" 2>/dev/null || true)"
    if [[ "$running_here" == "true" ]]; then
      if [[ "$FORCE" == "1" ]]; then
        warn "FORCE=1: skipping drain; in-flight requests and pending snapshot saves will be cut off"
      elif ! drain_local_rank; then
        printf 'FAIL: stop aborted before stopping any container (drain failed); hint: FORCE=1\n' >&2
        exit 1
      fi
    else
      log "rank 0 container is not running; nothing to drain"
    fi
  else
    warn "rank 0 container is not present here; cannot drain (stopping workers only)"
  fi

  STOP_ATTEMPTED=1
  log "Stopping $CONTAINER_NAME $where (up to ${STOP_TIMEOUT}s)"
  for index in $workers; do
    if (( THERE_CONTAINER[index] )); then
      stop_worker_rank "$index" &
      worker_pids+=("$!")
    fi
  done
  if (( HERE_CONTAINER )); then
    if ! stop_local_rank; then
      failed=1
    fi
  fi
  for worker_pid in "${worker_pids[@]}"; do
    wait "$worker_pid" || failed=1
  done
  if (( failed != 0 || UNKNOWN_SPARKS != 0 )); then
    printf 'FAIL: %s was not stopped/removed on every Spark (failed=%s unknown=%s)\n' "$CONTAINER_NAME" "$failed" "$UNKNOWN_SPARKS" >&2
    exit 1
  fi
  if (( SHUTDOWN_MODE && (SHUTDOWN_UNKNOWN_SPARKS > 0 || SHUTDOWN_DEGRADED_WORKERS > 0) )); then
    log "Stopped and removed $CONTAINER_NAME $where; shutdown/reboot in progress: unknown_workers=$SHUTDOWN_UNKNOWN_SPARKS degraded_workers=$SHUTDOWN_DEGRADED_WORKERS (degraded WARN)"
    printf 'WARN: shutdown/reboot in progress; stopped local/known ranks (unknown_workers=%s degraded_workers=%s)\n' "$SHUTDOWN_UNKNOWN_SPARKS" "$SHUTDOWN_DEGRADED_WORKERS"
    exit 0
  fi
  log "Stopped and removed $CONTAINER_NAME $where; its GPU memory is free again"
  printf 'PASS: stopped and removed %s %s\n' "$CONTAINER_NAME" "$where"
}

main "$@"
