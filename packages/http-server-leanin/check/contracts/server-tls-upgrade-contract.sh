#!/usr/bin/env bash
#
# Builds the independent OpenSSL TLS WebSocket upgrade peer into a private temporary directory and
# runs the built `http-server-leanin-server-tls-upgrade-contract` executable against it under a
# 300-second outer timeout. The executable generates and removes its own certificate fixtures
# under `${TMPDIR:-/tmp}/n238-server-tls-s4-<pid>`; this driver removes only its peer temp
# directory and propagates the executable's exit status.
#
# Usage: bash packages/http-server-leanin/check/contracts/server-tls-upgrade-contract.sh

set -u

script_dir=$(cd "$(dirname "$0")" && pwd)
package_dir=$(cd "$script_dir/../.." && pwd)
exe="$package_dir/.lake/build/bin/http-server-leanin-server-tls-upgrade-contract"

if [ ! -x "$exe" ]; then
  printf 'server-tls-upgrade-contract: executable not built: %s\n' "$exe" >&2
  exit 2
fi

tmp_base="${TMPDIR:-/tmp}"
if [ -z "$tmp_base" ]; then
  tmp_base="/tmp"
fi
tmp=$(mktemp -d "$tmp_base/n238-server-tls-s4-peer.XXXXXX") || exit 2

cleanup() {
  local code=$?
  rm -rf "$tmp" 2>/dev/null || true
  exit "$code"
}
trap cleanup EXIT

if ! cc -O2 -Wall -Wextra -o "$tmp/server-tls-ws-peer" "$script_dir/server-tls-ws-peer.c" -lssl -lcrypto; then
  printf 'server-tls-upgrade-contract: failed to compile the independent OpenSSL peer\n' >&2
  exit 2
fi

timeout 300 "$exe" --peer "$tmp/server-tls-ws-peer"
status=$?
exit "$status"
