#!/usr/bin/env bash
# Generate this start's API key: 32 bytes from /dev/urandom, SHA-256, 64 lowercase hex.
# Written to tmpfs (/run), mode 0600 (the engine refuses a key file other users can read),
# so it disappears at power-off. systemd runs it as ExecStartPre; start.sh passes the file
# to rank 0 with --api-key-file and sends the key in its own readiness/smoke checks.
set -euo pipefail
umask 077
install -d -m 0700 /run/dsv41-flash
tmp=$(mktemp /run/dsv41-flash/.api-key.XXXXXX)
trap 'rm -f "$tmp"' EXIT
head -c 32 /dev/urandom | sha256sum | cut -d' ' -f1 > "$tmp"
chmod 0600 "$tmp"
mv -f "$tmp" /run/dsv41-flash/api-key
trap - EXIT
printf 'dsv41-flash API KEY: %s\n' "$(cat /run/dsv41-flash/api-key)"
