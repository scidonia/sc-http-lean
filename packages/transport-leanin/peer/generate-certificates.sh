#!/bin/sh
# One-time fixture recipe for the TLS material the loopback peer and the check use.
#
# This script is NOT run by the check and is not a per-run step. The committed material under
# peer/fixtures/ is the authority: ca.crt, server.crt, server.key, and untrusted.crt are copied into
# the check's temp artifact directory and passed to the check as paths. Run this recipe only when
# deliberately regenerating that material, into a scratch directory, and copy the four artifacts
# into peer/fixtures/. The private keys are test-only.
#
# Creates, under the directory given as the first argument (default: certificates):
#   ca.crt          the authority the verified-success cases trust
#   server.crt/key  a leaf for the DNS name `localhost`, issued by ca.crt
#   untrusted.crt   a different authority, used as the trust-refusal case's anchor
#
# The validity is deliberately long and fixed by argument, not by a short per-run window; the
# committed fixtures are already inside their validity. No generated material is written under the
# package tree by the check: the check reads only the paths it is given.
set -eu

directory=${1:-certificates}
days=${2:-36500}

mkdir -p "$directory"

openssl req -x509 -newkey rsa:2048 -nodes -sha256 \
  -keyout "$directory/ca.key" -out "$directory/ca.crt" -days "$days" \
  -subj "/CN=transport-leanin peer CA" \
  -addext "basicConstraints=critical,CA:TRUE" \
  -addext "keyUsage=critical,keyCertSign,cRLSign" \
  >"$directory/ca.log" 2>&1

openssl req -x509 -newkey rsa:2048 -nodes -sha256 \
  -keyout "$directory/untrusted.key" -out "$directory/untrusted.crt" -days "$days" \
  -subj "/CN=transport-leanin untrusted CA" \
  -addext "basicConstraints=critical,CA:TRUE" \
  -addext "keyUsage=critical,keyCertSign,cRLSign" \
  >"$directory/untrusted.log" 2>&1

cat >"$directory/localhost.ext" <<'EOF'
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth
subjectAltName=DNS:localhost
EOF

openssl req -newkey rsa:2048 -nodes -sha256 \
  -keyout "$directory/server.key" -out "$directory/server.csr" \
  -subj "/CN=localhost" \
  >"$directory/server.log" 2>&1

openssl x509 -req -in "$directory/server.csr" \
  -CA "$directory/ca.crt" -CAkey "$directory/ca.key" -CAcreateserial \
  -out "$directory/server.crt" -days "$days" -sha256 \
  -extfile "$directory/localhost.ext" \
  >>"$directory/server.log" 2>&1

chmod 600 "$directory/ca.key" "$directory/server.key" "$directory/untrusted.key"

printf 'certificates written to %s; copy ca.crt, server.crt, server.key, and untrusted.crt to peer/fixtures/\n' "$directory"
