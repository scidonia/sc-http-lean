#!/usr/bin/env bash
# Compile-time opaque-resource contract for the public transport handles.
#
# `Connection`, `Stream`, `Takeover`, and `Exchange` are tokens of the runtime facade, and
# `TransportLeanin.H2.Outbound.Session`, `TransportLeanin.H2.Outbound.StreamHandle`,
# `TransportLeanin.H2.Outbound.DuplexHandle` and `TransportLeanin.H2.Outbound.SubscriptionHandle`
# are tokens of the outbound dispatcher: the carrier, the engine state, the mutable disposition,
# the connection lane, the command mailbox, the live stream set, the completion latch, the duplex
# response queue and the subscription delivery queue behind each live behind a private spec,
# so no generated eliminator may be reachable from outside the package. The contract
# compiles these consumers, each on its own as an ordinary source module, through one helper:
#
#   * `ConfigRecPresent.lean` resolves `TransportLeanin.Config.rec`, the generated recursor of a
#     public structure, and must compile and print that name. It is compiled immediately before
#     each absence probe below, in the same invocation: a probe is evidence only beside a control
#     observing the environment it was compiled in, because a broken import, a mistyped namespace,
#     or a `#check` that resolves no name at all would be refused just as well.
#   * `ConnectionRecAbsent.lean`, `StreamRecAbsent.lean`, `TakeoverRecAbsent.lean`,
#     `ExchangeRecAbsent.lean`, `OutboundSessionRecAbsent.lean`,
#     `OutboundHandleRecAbsent.lean`, `OutboundDuplexRecAbsent.lean`, and
#     `OutboundSubscriptionRecAbsent.lean` each resolve one handle's
#     generated recursor and require that the name be unavailable. A representation that exposes
#     the handle as a public structure
#     resolves the name and the compiler accepts the module, which fails that probe.
#   * `PublicObservers.lean` uses the documented read-only observations `Stream.response` and
#     `Takeover.prefetched` at their current result types; it must compile, because opacity removes
#     eliminators and nothing else.
#
# This script accepts neither an arbitrary nonzero status nor a bare mention of a handle as the
# expected error. For each probe it requires the same invocation's control to compile and print
# `TransportLeanin.Config.rec`, then exactly one located error whose whole stripped text equals that
# target's pinned missing-recursor diagnostic, so a different diagnostic, an extra error, a note, a
# warning, or a build that never reached the resolution (an import, syntax, or module-root failure)
# is reported as its own outcome rather than accepted. Results accumulate, so every target is
# reached and an earlier probe cannot mask a later assertion.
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

# The generated recursor of the public `Config` structure, which must resolve. If a control's
# resolution fails, the absence probe it precedes says nothing about the handle it names.
pinned_control='TransportLeanin.Config.rec'

# The public handles whose generated recursors must be unreachable, as `<probe stem>:<recursor>`:
# the stem names `<stem>RecAbsent.lean`, and the recursor is the full name that probe resolves.
# The outbound dispatcher probes import `TransportLeanin.H2.Outbound` directly, since the facade
# does not re-export it.
targets=(
  "Connection:TransportLeanin.Connection"
  "Stream:TransportLeanin.Stream"
  "Takeover:TransportLeanin.Takeover"
  "Exchange:TransportLeanin.Exchange"
  "OutboundSession:TransportLeanin.H2.Outbound.Session"
  "OutboundHandle:TransportLeanin.H2.Outbound.StreamHandle"
  "OutboundDuplex:TransportLeanin.H2.Outbound.DuplexHandle"
  "OutboundSubscription:TransportLeanin.H2.Outbound.SubscriptionHandle"
)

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

# LeanIn's `@[extern]` implementations live in its shared libraries. Importing a module that
# imports LeanIn runs its imported initializers through the interpreter, which resolves those
# externs only from libraries loaded into the process, so `lake build`'s LeanIn libraries are
# loaded before each consumer is compiled.
leanin_lib_dir="$package_root/.lake/packages/leanin/.lake/build/lib"
dynlib_flags=()
for lib in libnetuv.so libpinned_cell.so libleanin_LeanIn.so; do
  if [[ ! -f "$leanin_lib_dir/$lib" ]]; then
    printf 'FAIL opaque connection: missing LeanIn runtime library %s; build TransportLeanin first\n' \
      "$leanin_lib_dir/$lib" >&2
    exit 1
  fi
  dynlib_flags+=("--load-dynlib=$leanin_lib_dir/$lib")
done

# Compile one contract consumer with the package's environment. Sets consumer_output and
# consumer_status.
consumer_output=
consumer_status=0
compile_consumer() {
  local file=$1
  consumer_output=$(lake env lean "${dynlib_flags[@]}" "$file" 2>&1)
  consumer_status=$?
}

# The affirmative control, compiled in the same invocation immediately before a handle's probe.
check_control() {
  local target=$1
  compile_consumer "$contract_dir/ConfigRecPresent.lean"
  if [[ $consumer_status -ne 0 ]]; then
    printf 'FAIL opaque connection: the affirmative recursor control before the %s probe does not compile, so that probe proves nothing (exit %d):\n%s\n' \
      "$target" "$consumer_status" "$consumer_output"
    failures=$((failures + 1))
  elif ! printf '%s\n' "$consumer_output" | grep -qF -- "$pinned_control"; then
    printf 'FAIL opaque connection: the affirmative recursor control before the %s probe compiled without printing %s (exit %d):\n%s\n' \
      "$target" "$pinned_control" "$consumer_status" "$consumer_output"
    failures=$((failures + 1))
  else
    printf 'PASS opaque connection: the affirmative recursor control resolved and printed %s before the %s probe (exit 0)\n' \
      "$pinned_control" "$target"
  fi
}

# The absence probe for one handle: its generated recursor must be unavailable.
check_refusal() {
  local target=$1
  local recursor=$2
  local pinned_refusal="error(lean.unknownIdentifier): Unknown constant \`${recursor}.rec\`"
  compile_consumer "$contract_dir/${target}RecAbsent.lean"
  if [[ $consumer_status -eq 0 ]]; then
    printf 'FAIL opaque connection: the generated recursor %s.rec resolved, so the %s handle is not opaque (exit 0):\n%s\n' \
      "$recursor" "$target" "$consumer_output"
    failures=$((failures + 1))
  else
    local marker
    if marker=$(scaffolding_marker "$consumer_output"); then
      printf 'FAIL opaque connection: the %s recursor consumer failed before the resolution (%s; exit %d):\n%s\n' \
        "$target" "$marker" "$consumer_status" "$consumer_output"
      failures=$((failures + 1))
    else
      local diagnostics errors
      diagnostics=$(strip_locations "$consumer_output")
      errors=$(located_error_count "$consumer_output")
      if [[ "$diagnostics" != "$pinned_refusal" || $errors -ne 1 ]] \
        || has_unlocated_errors "$consumer_output"; then
        printf 'FAIL opaque connection: the %s recursor consumer did not report exactly the pinned missing-recursor refusal (expected %s; exit %d):\n%s\n' \
          "$target" "$pinned_refusal" "$consumer_status" "$consumer_output"
        failures=$((failures + 1))
      else
        printf 'PASS opaque connection: the compiler refused the %s recursor with the pinned unknown-constant diagnostic (exit %d)\n' \
          "$target" "$consumer_status"
      fi
    fi
  fi
}

# Every handle, each probe guarded by a control compiled in the same invocation just before it.
for entry in "${targets[@]}"; do
  target=${entry%%:*}
  recursor=${entry#*:}
  check_control "$target"
  check_refusal "$target" "$recursor"
done

# The positive consumer: the public observations must still elaborate.
compile_consumer "$contract_dir/PublicObservers.lean"
if [[ $consumer_status -ne 0 ]]; then
  printf 'FAIL opaque connection: the public observer consumer does not compile (exit %d):\n%s\n' \
    "$consumer_status" "$consumer_output"
  failures=$((failures + 1))
else
  printf 'PASS opaque connection: the public observer consumer compiles (exit 0)\n'
fi

if [[ $failures -ne 0 ]]; then
  printf 'opaque-connection contract failed: %d check(s) did not hold\n' "$failures" >&2
  exit 1
fi

printf 'opaque-connection contract holds\n'
