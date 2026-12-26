#!/usr/bin/env bash
#
# Credential runner for the loopback TransportQuic contract groups.
#
# Generates fresh CA, localhost server leaf, client identity, and untrusted-CA credentials with
# openssl under a temporary directory, exports their paths, and runs the requested group (or
# every registered group) through the built `transport-quic-check` executable.
#
# Usage:
#   bash tests/check.sh                 all registered contract groups
#   bash tests/check.sh --group <name>  one named contract group
#
# Exit status: 0 every selected group passed; otherwise the failing group's status (or a
# nonzero prerequisite/usage status).

set -euo pipefail

script_dir="$(CDPATH='' cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)" || {
  printf 'check: cannot resolve the script directory\n' >&2
  exit 2
}
pkg_root="$(CDPATH='' cd -- "$script_dir/.." && pwd)" || {
  printf 'check: cannot resolve the package root\n' >&2
  exit 2
}

fail() {
  printf 'check: %s\n' "$*" >&2
  exit 1
}

for tool in openssl mktemp bash; do
  command -v "$tool" >/dev/null 2>&1 || fail "$tool is not on PATH"
done

tmp="$(mktemp -d "${TMPDIR:-/tmp}/transport-quic-check.XXXXXX")" || {
  printf 'check: cannot create a temporary directory\n' >&2
  exit 2
}

cleanup() {
  local status=$?
  trap - EXIT INT TERM
  if [[ -n "${tmp:-}" && -d "$tmp" ]]; then
    if ! rm -rf "$tmp"; then
      printf 'check: could not remove the temporary directory %s\n' "$tmp" >&2
      if [[ "$status" -eq 0 ]]; then
        status=2
      fi
    fi
  fi
  exit "$status"
}
trap cleanup EXIT INT TERM

generate_credentials() {
  local dir=$1
  if ! openssl req -x509 -newkey rsa:2048 -nodes -sha256 \
    -keyout "$dir/ca.key" -out "$dir/ca.crt" -days 2 \
    -subj "/CN=transport-quic check CA" \
    -addext "basicConstraints=critical,CA:TRUE" \
    -addext "keyUsage=critical,keyCertSign,cRLSign" >"$dir/ca.log" 2>&1; then
    printf 'check: could not generate the CA certificate\n' >&2
    return 1
  fi
  if ! openssl req -x509 -newkey rsa:2048 -nodes -sha256 \
    -keyout "$dir/untrusted.key" -out "$dir/untrusted.crt" -days 2 \
    -subj "/CN=transport-quic check untrusted CA" \
    -addext "basicConstraints=critical,CA:TRUE" \
    -addext "keyUsage=critical,keyCertSign,cRLSign" >"$dir/untrusted.log" 2>&1; then
    printf 'check: could not generate the untrusted CA certificate\n' >&2
    return 1
  fi
  printf '%s\n' \
    'basicConstraints=critical,CA:FALSE' \
    'keyUsage=critical,digitalSignature,keyEncipherment' \
    'extendedKeyUsage=serverAuth' \
    'subjectAltName=DNS:localhost' >"$dir/localhost.ext"
  if ! openssl req -newkey rsa:2048 -nodes -sha256 \
    -keyout "$dir/server.key" -out "$dir/server.csr" -subj "/CN=localhost" \
    >"$dir/server.log" 2>&1 ||
    ! openssl x509 -req -in "$dir/server.csr" -CA "$dir/ca.crt" -CAkey "$dir/ca.key" \
      -CAcreateserial -out "$dir/server.crt" -days 2 -sha256 \
      -extfile "$dir/localhost.ext" >>"$dir/server.log" 2>&1; then
    printf 'check: could not generate the localhost server leaf certificate\n' >&2
    return 1
  fi
  printf '%s\n' \
    'basicConstraints=critical,CA:FALSE' \
    'keyUsage=critical,digitalSignature,keyEncipherment' \
    'extendedKeyUsage=clientAuth' >"$dir/client.ext"
  if ! openssl req -newkey rsa:2048 -nodes -sha256 \
    -keyout "$dir/client.key" -out "$dir/client.csr" \
    -subj "/CN=transport-quic check client" >"$dir/client.log" 2>&1 ||
    ! openssl x509 -req -in "$dir/client.csr" -CA "$dir/ca.crt" -CAkey "$dir/ca.key" \
      -CAcreateserial -out "$dir/client.crt" -days 2 -sha256 \
      -extfile "$dir/client.ext" >>"$dir/client.log" 2>&1; then
    printf 'check: could not generate the client identity leaf certificate\n' >&2
    return 1
  fi
  return 0
}

generate_credentials "$tmp" || exit 1

export TRANSPORT_QUIC_CA="$tmp/ca.crt"
export TRANSPORT_QUIC_UNTRUSTED_CA="$tmp/untrusted.crt"
export TRANSPORT_QUIC_SERVER_CERT="$tmp/server.crt"
export TRANSPORT_QUIC_SERVER_KEY="$tmp/server.key"
export TRANSPORT_QUIC_CLIENT_CERT="$tmp/client.crt"
export TRANSPORT_QUIC_CLIENT_KEY="$tmp/client.key"

run_group() {
  local group=$1
  ( cd "$pkg_root" && lake exe transport-quic-check --group "$group" )
}

all_groups=(H3T1 H3R1 H3S1 H3S2 H3S3 H3S4)

if [[ "$#" -eq 0 ]]; then
  status=0
  for group in "${all_groups[@]}"; do
    if ! run_group "$group"; then
      status=1
    fi
  done
  exit "$status"
elif [[ "$#" -eq 2 && "$1" == "--group" ]]; then
  case "$2" in
    H3T1|H3R1|H3S1|H3S2|H3S3|H3S4)
      run_group "$2"
      ;;
    *)
      printf 'check: unknown group: %s\n' "$2" >&2
      exit 2
      ;;
  esac
else
  printf 'usage: check.sh [--group <name>]\n' >&2
  exit 2
fi
