#!/usr/bin/env bash
# Generate the API key if /run/dsv41-flash/api-key is absent: 32 bytes from /dev/urandom,
# SHA-256, 64 lowercase hex. Written to tmpfs (/run), mode 0600 (the engine refuses a key
# file other users can read), so it disappears at power-off.
# Never prints the key: read /run/dsv41-flash/api-key locally (0600 root) when you need it.
set -euo pipefail
umask 077
install -d -m 0700 /run/dsv41-flash
tmp=$(mktemp /run/dsv41-flash/.api-key.XXXXXX)
trap 'rm -f "$tmp"' EXIT
head -c 32 /dev/urandom | sha256sum | cut -d' ' -f1 > "$tmp"
chmod 0600 "$tmp"
mv -f "$tmp" /run/dsv41-flash/api-key
trap - EXIT
