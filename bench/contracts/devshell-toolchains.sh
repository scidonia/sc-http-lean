#!/usr/bin/env bash
# Contract: the flake's dev shell hermetically declares the anchor toolchains.
#
# Actor: a clean environment invoking the dev shell (`nix develop -i`).
# Boundary: the shell environment inside the changed tree's `nix develop -i` shell.
# Outcome: node, cargo, rustc and h2load each resolve to one non-empty path; the
# three anchor toolchains resolve under /nix/store, never the host profile.
# Version values are deliberately never asserted. Each probe line carries its
# tool as a label, so the shellHook's banner and any other non-probe stdout
# lines neither satisfy nor shift an assertion.
set -u

# The probe is a program for the inner shell, not an expression of this one.
# shellcheck disable=SC2016
probe='for t in node cargo rustc h2load; do printf "PROBE %s %s\n" "$t" "$(command -v "$t")"; done'
if ! out="$(nix develop "path:$PWD" -i -c sh -c "$probe")"; then
  printf 'FAIL: the dev shell invocation itself failed\n' >&2
  exit 1
fi

fail=0
for tool in node cargo rustc h2load; do
  case "$tool" in
  h2load) hermetic=0 ;;
  *) hermetic=1 ;;
  esac
  matches=0
  resolved=""
  while IFS= read -r line; do
    case "$line" in
    "PROBE $tool "?*)
      matches=$((matches + 1))
      resolved="${line#PROBE "$tool" }"
      ;;
    esac
  done <<EOF
$out
EOF
  if [ "$matches" -eq 0 ]; then
    printf 'FAIL %s: no path resolves inside the dev shell\n' "$tool" >&2
    fail=1
  elif [ "$matches" -gt 1 ]; then
    printf 'FAIL %s: %d probe lines, expected exactly one\n' "$tool" "$matches" >&2
    fail=1
  elif [ "$hermetic" -eq 1 ]; then
    case "$resolved" in
    /nix/store/*) printf 'PASS %s -> %s\n' "$tool" "$resolved" ;;
    *)
      printf 'FAIL %s: resolves outside the hermetic store: %s\n' "$tool" "$resolved" >&2
      fail=1
      ;;
    esac
  else
    printf 'PASS %s -> %s\n' "$tool" "$resolved"
  fi
done
exit "$fail"
