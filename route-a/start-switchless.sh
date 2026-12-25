#!/usr/bin/env bash
# -----------------------------------------------------------------------------
# start-switchless.sh — serve the 1214 service on four DGX Sparks cabled as a
# ring without a switch.
#
# Usage: ./start-switchless.sh [restart] [extra tensorfold-native serve args]
#   DRY_RUN=1 ./start-switchless.sh   print the ring found and docker commands
#
# Cable the Sparks in ring order (each CX7 port to a neighbour, one subnet per
# cable) and list WORKER .. WORKER3 in scripts/local.sh in that order. This
# wrapper selects FABRIC_EXPECT=ring and delegates to ./start.sh. Stop it with
# ./stop.sh.
# -----------------------------------------------------------------------------
set -euo pipefail
SCRIPT_DIR="$(cd -- "$(dirname -- "$(readlink -f "${BASH_SOURCE[0]}")")" && pwd -P)"

# Print the header comment block as usage text.
usage() {
  awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0"
}

# Show wrapper help, then continue into start.sh help.
# Args: $1 — first CLI argument.
handle_help() {
  case "${1:-}" in
    help|-h|--help)
      usage
      echo
      echo "./start.sh's options:"
      echo
      ;;
  esac
}

handle_help "${1:-}"
export FABRIC_EXPECT="ring"
exec "$SCRIPT_DIR/start.sh" "$@"
