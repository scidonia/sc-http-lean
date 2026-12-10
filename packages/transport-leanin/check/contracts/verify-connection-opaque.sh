#!/usr/bin/env bash
# Compile-time opaque-resource contract for the public `TransportLeanin.Connection` handle.
#
# The handle is a token: the pinned carrier, its origin, and the carrier's mutable exchange
# disposition live behind a private spec, so no generated eliminator may be reachable from outside
# the package. The contract has three consumers, each compiled on its own as an ordinary source
# module:
#
#   * `ConnectionRecPresent.lean` resolves `TransportLeanin.Config.rec`, the generated recursor of a
#     public structure, and must compile and print that name. The absence probe below is evidence
#     only beside this control: a broken import, a mistyped namespace, or a `#check` that resolves
#     no name at all would be refused just as well, and the control rules that out.
#   * `PublicObservers.lean` uses the documented read-only observations `Stream.response` and
#     `Takeover.prefetched` at their current result types; it must compile, because opacity removes
#     eliminators and nothing else.
#   * `ConnectionRecAbsent.lean` resolves `TransportLeanin.Connection.rec` and requires that the
#     generated recursor be unavailable. A representation that exposes `Connection` as a public
#     structure resolves the name and the compiler accepts the module, which fails this check.
#
# This script accepts neither an arbitrary nonzero status nor a bare mention of the handle as the
# expected error. It requires the negative consumer to fail with exactly one located error whose
# whole stripped text equals the pinned missing-recursor diagnostic, so a different diagnostic, an
# extra error, a note, a warning, or a build that never reached the resolution (an import, syntax,
# or module-root failure) is reported as its own outcome rather than accepted.
#
# Run from the package root through the flake, which builds the library first and then runs this
# script (the focused command does exactly this):
#
#   nix develop "path:$PWD" -c bash -c 'cd packages/transport-leanin && lake build TransportLeanin && bash check/contracts/verify-connection-opaque.sh'

set -u

package_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
cd "$package_root" || exit 1

contract_dir=check/contracts
failures=0

# The one refusal the opaque representation must produce for the negative consumer.
pinned_refusal='error(lean.unknownIdentifier): Unknown constant `TransportLeanin.Connection.rec`'

# The generated recursor of the public `Config` structure, which must resolve. If this control's
# resolution fails, the negative consumer's failure says nothing about the connection handle.
pinned_control='TransportLeanin.Config.rec'

# Strip only the compiler's `<path>:line:col: ` location prefix from each diagnostic's first line.
# Continuation lines are compared byte for byte.
strip_locations() {
  printf '%s\n' "$1" | sed -E 's/^[^[:space:]]+:[0-9]+:[0-9]+: //'
}

located_error_count() {
  printf '%s\n' "$1" | grep -cE '^[^[:space:]]+:[0-9]+:[0-9]+: error' || true
}

has_unlocated_errors() {
  printf '%s\n' "$1" | grep -qE '^error([(: ]|$)'
}

# Print the first scaffolding marker found in an output, or nothing. A build that fails before it
# reaches the resolution has observed nothing about the handle.
scaffolding_marker() {
  local output=$1
  local marker
  for marker in 'unknown module' 'bad import' 'cannot import' \
    'unexpected token' 'unexpected end' 'syntax error' 'unknown package' \
    'no such file'; do
    if printf '%s\n' "$output" | grep -qiF -- "$marker"; then
      printf '%s' "$marker"
      return 0
    fi
  done
  return 1
}

# Compile one contract consumer with the package's environment. Sets consumer_output and
# consumer_status.
consumer_output=
consumer_status=0
compile_consumer() {
  local file=$1
  consumer_output=$(lake env lean "$file" 2>&1)
  consumer_status=$?
}

# The affirmative control: the same resolution mechanism must succeed for a known public recursor.
compile_consumer "$contract_dir/ConnectionRecPresent.lean"
if [[ $consumer_status -ne 0 ]]; then
  printf 'FAIL opaque connection: the affirmative recursor control does not compile, so the absence probe proves nothing (exit %d):\n%s\n' \
    "$consumer_status" "$consumer_output"
  failures=$((failures + 1))
elif ! printf '%s\n' "$consumer_output" | grep -qF -- "$pinned_control"; then
  printf 'FAIL opaque connection: the affirmative recursor control compiled without printing %s (exit %d):\n%s\n' \
    "$pinned_control" "$consumer_status" "$consumer_output"
  failures=$((failures + 1))
else
  printf 'PASS opaque connection: the affirmative recursor control resolved and printed %s (exit 0)\n' \
    "$pinned_control"
fi

# The positive consumer: the public observations must still elaborate.
compile_consumer "$contract_dir/PublicObservers.lean"
if [[ $consumer_status -ne 0 ]]; then
  printf 'FAIL opaque connection: the public observer consumer does not compile (exit %d):\n%s\n' \
    "$consumer_status" "$consumer_output"
  failures=$((failures + 1))
else
  printf 'PASS opaque connection: the public observer consumer compiles (exit 0)\n'
fi

# The negative consumer: the generated recursor must be unavailable.
compile_consumer "$contract_dir/ConnectionRecAbsent.lean"
if [[ $consumer_status -eq 0 ]]; then
  printf 'FAIL opaque connection: the generated recursor TransportLeanin.Connection.rec resolved, so the handle is not opaque (exit 0):\n%s\n' \
    "$consumer_output"
  failures=$((failures + 1))
else
  marker=
  if marker=$(scaffolding_marker "$consumer_output"); then
    printf 'FAIL opaque connection: the recursor consumer failed before the resolution (%s; exit %d):\n%s\n' \
      "$marker" "$consumer_status" "$consumer_output"
    failures=$((failures + 1))
  else
    diagnostics=$(strip_locations "$consumer_output")
    errors=$(located_error_count "$consumer_output")
    if [[ "$diagnostics" != "$pinned_refusal" || $errors -ne 1 ]] \
      || has_unlocated_errors "$consumer_output"; then
      printf 'FAIL opaque connection: the recursor consumer did not report exactly the pinned missing-recursor refusal (expected %s; exit %d):\n%s\n' \
        "$pinned_refusal" "$consumer_status" "$consumer_output"
      failures=$((failures + 1))
    else
      printf 'PASS opaque connection: the compiler refused the generated recursor with the pinned unknown-constant diagnostic (exit %d)\n' \
        "$consumer_status"
    fi
  fi
fi

if [[ $failures -ne 0 ]]; then
  printf 'opaque-connection contract failed: %d check(s) did not hold\n' "$failures" >&2
  exit 1
fi

printf 'opaque-connection contract holds\n'
