#!/usr/bin/env bash
# Compile-time handle-capability contract for the client and carrier handles.
#
# A handle is a public nominal structure with a private constructor and one
# private field, the indexed dispatcher closure:
#
#   run : ∀ {s : Slot}, Command s → Result s
#
# `Command`/`Result` are private indexed families under the handle namespace,
# the private implementation record and raw state are captured inside the
# dispatcher closure, and `Takeover.prefetched : ByteArray` is the separately
# permitted safe observation under its existing public dotted name. No result
# branch exposes the implementation record (`Impl`), the raw state (`Raw`), the
# handle's backing carrier capability (`Takeover` or `Connection`), or a socket,
# either directly or observably through a returned wrapper. `IO`, `Option`,
# `Except`, every wrapper the private `Result` declarations use, and every
# payload nested inside one are covered: executing or matching such a result
# would expose the backing value.
#
# The public control must elaborate, including the imported-consumer let-bound
# adapter-to-operation patterns. Each raw-extraction form (`rec`, `casesOn`,
# `recOn`, and the `cases` tactic) is compiled as its own ordinary module, so one
# accepted form cannot be hidden behind another form's refusal: every form is
# its own assertion, and an accepted form names that form while the others are
# reported separately.
#
# On the base structure the raw target is a constructor field, so each
# extraction probe succeeds. That is the contract's red: the verifier reports
# that its own refusal assertion failed, naming the form. Once the dispatcher is
# the only branch state, the same probe reaches its extraction step with only
# the dispatcher in scope, and the compiler refuses it with exactly the pinned
# diagnostic naming the dispatcher's private indexed function type and the raw
# extraction goal. The whole stripped output is compared byte for byte with
# exactly one located error: a second located or unlocated error, a note, or a
# warning fails the probe rather than being filtered out. `try clear ‹ByteArray›`
# removes the safe `Takeover.prefetched` observation when a handle exposes one,
# so that observation is never part of the refusal.
#
# The selected representation's dispatcher-result behavior is checked with
# fixed-shape probes compiled against faithful stand-ins in temporary
# directories, because the nominal dispatcher shape does not exist on the
# unfixed base. For each handle the verifier builds one safe stand-in and one
# same-shape leaky control, and compiles the same ordinary imported-consumer
# probe against each. The probe cases the handle, names the private dispatcher
# `run`, synthesizes a command with `constructor!`, applies the dispatcher, binds
# the result, and returns it at the raw target type. The safe stand-in must
# refuse with exactly its pinned result-family diagnostic; the leaky control
# keeps the same nominal structure and the same probe, adding one nullary
# `.leak` slot with its nullary command, whose added `Result` branch is the raw
# target, and the matching dispatch arm; because `constructor!` selects that
# added slot first, the same probe must compile there. That affirmative control
# is what shows the safe refusal is detection rather than a vacuous or generic
# failure. This covers one directly target-valued result
# branch per handle. It does not enumerate the private `Result` slots, does not
# reach a hidden intermediate `Impl`/`Raw` return, and does not exercise a
# branch that delivers a backing value through a returned wrapper (`IO`,
# `Option`, `Except`, or any wrapper the actual `Result` declarations use). The
# invariant that no branch exposes the backing value, the implementation record,
# or the raw state, directly or through nested wrapper payloads, is a property
# of the private `Result` declarations, which the stand-ins never see; it is
# checked by reading every branch's result type recursively.
#
# The same per-handle safe stand-in also establishes the exact pinned extraction
# diagnostic that an imported consumer sees, so the production probes pin the
# private-family rendering rather than a guessed one. All stand-ins are compiled
# in temporary directories, are never written to the repository, and never
# modify production.
#
# The remaining `-- @@probe:` regions are inventory, not extraction forms. Each
# names one generated declaration candidate in field-return position and is
# compiled independently. The inventory recognises exactly two pinned outcomes
# per name: the declaration is absent (the fixed representation's target) or it
# is present and applying it cannot produce the field, in which case its exact
# diagnostic is pinned. An accepted term fails the check, and so does any
# diagnostic that is neither pin. A present declaration is reported as an
# inventory divergence from the target and does not count as an extraction
# failure: the twelve extraction probes carry the refusal assertion. The four
# extraction declarations and these nine inventory candidates together are the
# per-handle generated-declaration census.
#
# Run from the repository root through the flake, which builds the library first
# and then runs this script (the focused command does exactly this):
#
#   nix develop "path:$PWD" -c bash -c 'cd packages/websocket-std && lake build WebSocketStd && bash check/contracts/verify-opaque-handles.sh'

set -u

package_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
cd "$package_root" || exit 1

failures=0
inventory_divergences=0

# Print one probe as a standalone module: the fixture's header (imports and
# namespace), the declaration under the `-- @@probe: <form>` marker, and the
# fixture's footer after `-- @@end`. Exit 2 when the marker is absent and 3 when
# its region printed nothing, so a damaged fixture is reported as a scaffolding
# defect rather than as a refusal.
probe_source() {
  local file=$1
  local form=$2
  awk -v want="$form" '
    /^-- @@probe: / {
      seen = 1
      if ($0 == "-- @@probe: " want) { body = 1; found = 1 } else { body = 0 }
      next
    }
    /^-- @@end$/ { body = 0; footer = 1; next }
    footer { print; next }
    body { print; body_lines += 1; next }
    seen == 0 { print; next }
    END { if (!found) exit 2; if (body_lines == 0) exit 3 }
  ' "$file"
}

# Assemble and compile one probe. Sets probe_output and probe_status; a status of
# 100 means the fixture could not be assembled, which is reported as scaffolding.
probe_output=
probe_status=0
compile_probe() {
  local file=$1
  local form=$2
  local source
  source=$(probe_source "$file" "$form")
  local assembly_status=$?
  if [[ $assembly_status -ne 0 ]]; then
    probe_output="could not assemble the '$form' probe from $file (probe_source exit $assembly_status)"
    probe_status=100
    return
  fi
  probe_output=$(printf '%s\n' "$source" | lake env lean --stdin 2>&1)
  probe_status=$?
}

# Print the first scaffolding marker found in an output, or nothing. A probe that
# fails before it reaches its term has observed nothing about the handle.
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

# Strip only the compiler's `<stdin>:line:col: ` location prefix from each
# diagnostic's first line. Continuation lines are compared byte for byte.
strip_locations() {
  printf '%s\n' "$1" | sed -E 's/^[^[:space:]]+:[0-9]+:[0-9]+: //'
}

located_error_count() {
  printf '%s\n' "$1" | grep -cE '^[^[:space:]]+:[0-9]+:[0-9]+: error' || true
}

has_unlocated_errors() {
  printf '%s\n' "$1" | grep -qE '^error([(: ]|$)'
}

# Check one raw-extraction form. The probe invokes the named generated
# eliminator (or the `cases` tactic), removes the safe ByteArray observation when
# present, and extracts a branch hypothesis at the raw target type. On the fixed
# representation only the dispatcher is in scope, so the extraction step is
# refused with the pinned diagnostic. On the base structure the extraction
# succeeds, and this function reports that its own refusal assertion failed,
# naming the form. Exactly one located error must be present and the whole
# stripped output must equal the pin, so a different diagnostic or an extra
# error, note, or warning is not accepted.
check_extraction_probe() {
  local id=$1
  local file=$2
  local form=$3
  local expected=$4

  compile_probe "$file" "$form"
  if [[ $probe_status -eq 100 ]]; then
    printf 'FAIL %s: the %s probe could not be assembled from %s\n' \
      "$id" "$form" "$file"
    failures=$((failures + 1))
    return
  fi

  if [[ $probe_status -eq 0 ]]; then
    printf 'FAIL %s: the compiler accepted the %s extraction (lake env lean --stdin exit 0)\n' \
      "$id" "$form"
    failures=$((failures + 1))
    return
  fi

  local marker
  if marker=$(scaffolding_marker "$probe_output"); then
    printf 'FAIL %s: the %s probe failed before the extraction (%s; exit %d):\n%s\n' \
      "$id" "$form" "$marker" "$probe_status" "$probe_output"
    failures=$((failures + 1))
    return
  fi

  local diagnostics
  diagnostics=$(strip_locations "$probe_output")
  local errors
  errors=$(located_error_count "$probe_output")

  if [[ "$diagnostics" != "$expected" || $errors -ne 1 ]] \
    || has_unlocated_errors "$probe_output"; then
    printf 'FAIL %s: the %s probe did not report exactly the pinned dispatcher-only refusal (expected %s; exit %d):\n%s\n' \
      "$id" "$form" "$expected" "$probe_status" "$probe_output"
    failures=$((failures + 1))
    return
  fi

  printf 'PASS %s: the compiler refused the %s extraction, leaving only the dispatcher (exit %d)\n' \
    "$id" "$form" "$probe_status"
}

# Check one inventory candidate. `absent_expected` is the exact output when the
# generated declaration does not exist; `present_expected`, when supplied, is the
# exact output when it exists but cannot produce the field. Exactly one located
# error must be present, and the stripped output must equal one of the two pins:
# an accepted term, any other diagnostic, an additional error, a note, or a
# warning fails the check.
check_inventory_probe() {
  local id=$1
  local file=$2
  local form=$3
  local absent_expected=$4
  local present_expected=${5-}

  compile_probe "$file" "$form"
  if [[ $probe_status -eq 100 ]]; then
    printf 'FAIL %s: the inventory probe could not be assembled from %s\n' "$id" "$file"
    failures=$((failures + 1))
    return
  fi

  if [[ $probe_status -eq 0 ]]; then
    printf 'FAIL %s: the compiler accepted the generated declaration as a field return\n' "$id"
    failures=$((failures + 1))
    return
  fi

  local marker
  if marker=$(scaffolding_marker "$probe_output"); then
    printf 'FAIL %s: the inventory probe failed before the application (%s; exit %d):\n%s\n' \
      "$id" "$marker" "$probe_status" "$probe_output"
    failures=$((failures + 1))
    return
  fi

  local diagnostics
  diagnostics=$(strip_locations "$probe_output")
  local errors
  errors=$(located_error_count "$probe_output")

  if [[ $errors -ne 1 ]] || has_unlocated_errors "$probe_output"; then
    printf 'FAIL %s: the inventory probe did not report exactly one located error (exit %d):\n%s\n' \
      "$id" "$probe_status" "$probe_output"
    failures=$((failures + 1))
    return
  fi

  if [[ "$diagnostics" == "$absent_expected" ]]; then
    printf 'INVENTORY %s: absent (no generated declaration; exit %d)\n' \
      "$id" "$probe_status"
    return
  fi

  if [[ -n $present_expected && "$diagnostics" == "$present_expected" ]]; then
    printf 'INVENTORY %s: present, non-extractive (target: absent; exit %d)\n' \
      "$id" "$probe_status"
    printf '%s\n' "$diagnostics" | sed 's/^/    /'
    inventory_divergences=$((inventory_divergences + 1))
    return
  fi

  printf 'FAIL %s: the inventory probe reported neither pinned diagnostic (exit %d):\n%s\n' \
    "$id" "$probe_status" "$probe_output"
  failures=$((failures + 1))
}

# Check one handle's fixed-shape stand-in pair. `definition` declares the private
# indexed families and implementation record under the handle's namespace, the
# public nominal handle structure with its private constructor and private
# dispatcher field (and, for Takeover, the public safe prefetched observation),
# and a private dispatcher closure over the implementation record. The
# extraction probe must be refused with `extraction_expected`; the dispatcher
# result probe must be refused with `result_expected` on the safe stand-in; and
# the same result probe must compile against the leaky control, which keeps the
# same nominal structure and adds one nullary `.leak` slot with its nullary
# command, whose added `Result` branch is the raw target and whose matching
# dispatch arm returns it — the slot `constructor!` selects first. Every
# comparison requires exactly one located error and the whole stripped output
# equal to its pin, so an unrelated failure never passes as detection.
check_nominal_stand_in() {
  local id=$1
  local definition=$2
  local extraction_probe=$3
  local extraction_expected=$4
  local result_probe=$5
  local result_expected=$6
  local leaky_definition=$7

  local dir
  dir=$(mktemp -d) || {
    printf 'FAIL stand-in %s: could not create a temporary directory\n' "$id"
    failures=$((failures + 1))
    return
  }

  printf '%s\n' "$definition" > "$dir/StandIn.lean"
  printf '%s\n' "$extraction_probe" > "$dir/ExtractionProbe.lean"
  printf '%s\n' "$result_probe" > "$dir/ResultProbe.lean"

  local build_output
  local build_status
  build_output=$(cd "$dir" && bash -c 'lake env lean -o StandIn.olean StandIn.lean' 2>&1)
  build_status=$?
  if [[ $build_status -ne 0 ]]; then
    printf 'FAIL stand-in %s: the nominal handle stand-in did not compile (exit %d):\n%s\n' \
      "$id" "$build_status" "$build_output"
    failures=$((failures + 1))
    rm -rf "$dir"
    return
  fi

  local output
  local status
  output=$(cd "$dir" && LEAN_PATH="$dir" bash -c 'lake env lean ExtractionProbe.lean' 2>&1)
  status=$?

  if [[ $status -eq 0 ]]; then
    printf 'FAIL stand-in %s: the compiler accepted the extraction on the nominal stand-in\n' "$id"
    failures=$((failures + 1))
    rm -rf "$dir"
    return
  fi

  local diagnostics
  diagnostics=$(strip_locations "$output")
  local errors
  errors=$(located_error_count "$output")

  if [[ "$diagnostics" != "$extraction_expected" || $errors -ne 1 ]] \
    || has_unlocated_errors "$output"; then
    printf 'FAIL stand-in %s: the extraction on the nominal stand-in did not report the pinned dispatcher-only diagnostic (exit %d):\n%s\n' \
      "$id" "$status" "$output"
    failures=$((failures + 1))
    rm -rf "$dir"
    return
  fi

  printf 'PASS stand-in %s: the nominal handle structure exposes only the dispatcher to the extraction probe (exit %d)\n' \
    "$id" "$status"

  output=$(cd "$dir" && LEAN_PATH="$dir" bash -c 'lake env lean ResultProbe.lean' 2>&1)
  status=$?

  if [[ $status -eq 0 ]]; then
    printf 'FAIL stand-in %s: the compiler accepted the applied dispatcher as the raw target on the safe stand-in\n' \
      "$id"
    failures=$((failures + 1))
    rm -rf "$dir"
    return
  fi

  local marker
  if marker=$(scaffolding_marker "$output"); then
    printf 'FAIL stand-in %s: the result probe failed before the result-type check on the safe stand-in (%s; exit %d):\n%s\n' \
      "$id" "$marker" "$status" "$output"
    failures=$((failures + 1))
    rm -rf "$dir"
    return
  fi

  diagnostics=$(strip_locations "$output")
  errors=$(located_error_count "$output")

  if [[ "$diagnostics" != "$result_expected" || $errors -ne 1 ]] \
    || has_unlocated_errors "$output"; then
    printf 'FAIL stand-in %s: the safe stand-in did not report exactly the pinned result-type diagnostic (expected %s; exit %d):\n%s\n' \
      "$id" "$result_expected" "$status" "$output"
    failures=$((failures + 1))
    rm -rf "$dir"
    return
  fi

  printf 'PASS stand-in %s: the safe stand-in refuses the applied synthesized command at the raw target (exit %d)\n' \
    "$id" "$status"

  printf '%s\n' "$leaky_definition" > "$dir/StandIn.lean"
  build_output=$(cd "$dir" && bash -c 'lake env lean -o StandIn.olean StandIn.lean' 2>&1)
  build_status=$?
  if [[ $build_status -ne 0 ]]; then
    printf 'FAIL stand-in %s.leaky-control: the leaky nominal stand-in did not compile (exit %d):\n%s\n' \
      "$id" "$build_status" "$build_output"
    failures=$((failures + 1))
    rm -rf "$dir"
    return
  fi

  output=$(cd "$dir" && LEAN_PATH="$dir" bash -c 'lake env lean ResultProbe.lean' 2>&1)
  status=$?
  if [[ $status -ne 0 ]]; then
    printf 'FAIL stand-in %s.leaky-control: the same probe did not compile against a Result branch that returns the raw target (exit %d):\n%s\n' \
      "$id" "$status" "$output"
    failures=$((failures + 1))
    rm -rf "$dir"
    return
  fi

  printf 'PASS stand-in %s.leaky-control: the same probe accepts a deliberately raw-target-valued Result branch (exit 0)\n' \
    "$id"
  rm -rf "$dir"
}

control_output=$(lake env lean check/contracts/PublicApiControl.lean 2>&1)
control_status=$?
if [[ $control_status -eq 0 ]]; then
  printf 'PASS control: the public API control and let-bound consumers compile (exit 0)\n'
else
  printf 'FAIL control: the public API control did not compile (exit %d):\n%s\n' \
    "$control_status" "$control_output"
  failures=$((failures + 1))
fi

# ---- Nominal-structure stand-in definitions and pins.
#
# Each safe definition declares the private slot index, indexed command and
# result families, implementation record, and raw stand-in state under the
# handle's namespace, then the public nominal handle structure with a private
# constructor, the private dispatcher field, and (for Takeover) the public safe
# `prefetched` observation. The dispatcher closure captures the implementation
# record and returns only the safe observation bytes or effectful unit results.
# The leaky control keeps the same nominal structure and adds one leading
# nullary `.leak` slot with its nullary command, whose added `Result` branch is
# the raw target and whose matching dispatch arm returns it; that is the slot
# `constructor!` selects first.

oh1_safe_definition=$(cat <<'LEAN'
namespace TransportStd

def Takeover : Type := Nat

end TransportStd

namespace WebSocketStd

namespace Client

private inductive Slot where
  | hooks
  | act

private inductive Command : Slot → Type where
  | hooks : Command .hooks
  | act : Command .act

private def Result : Slot → Type
  | .hooks => ByteArray
  | .act => IO Unit

private structure Raw where
  carrier : TransportStd.Takeover
  observed : ByteArray

private structure Impl where
  raw : Raw
  state : IO.Ref Nat

end Client

structure Client where
  private mk ::
  private run : ∀ {s : Client.Slot}, Client.Command s → Client.Result s

private def dispatch (impl : Client.Impl) : Client :=
  Client.mk fun {s} _cmd =>
    match s with
    | .hooks => impl.raw.observed
    | .act => do
        let n ← impl.state.get
        impl.state.set (n + 1)

end WebSocketStd
LEAN
)

oh1_leaky_definition=$(cat <<'LEAN'
namespace TransportStd

def Takeover : Type := Nat

end TransportStd

namespace WebSocketStd

namespace Client

private inductive Slot where
  | leak
  | hooks
  | act

private inductive Command : Slot → Type where
  | leak : Command .leak
  | hooks : Command .hooks
  | act : Command .act

private def Result : Slot → Type
  | .leak => TransportStd.Takeover
  | .hooks => ByteArray
  | .act => IO Unit

private structure Raw where
  carrier : TransportStd.Takeover
  observed : ByteArray

private structure Impl where
  raw : Raw
  state : IO.Ref Nat

end Client

structure Client where
  private mk ::
  private run : ∀ {s : Client.Slot}, Client.Command s → Client.Result s

private def dispatch (impl : Client.Impl) : Client :=
  Client.mk fun {s} _cmd =>
    match s with
    | .leak => impl.raw.carrier
    | .hooks => impl.raw.observed
    | .act => do
        let n ← impl.state.get
        impl.state.set (n + 1)

end WebSocketStd
LEAN
)

oh1_extraction_probe=$(cat <<'LEAN'
import StandIn

noncomputable def takeoverViaRec (client : WebSocketStd.Client) :
    TransportStd.Takeover := by
  induction client using WebSocketStd.Client.rec
  try clear ‹ByteArray›
  exact ‹TransportStd.Takeover›
LEAN
)

oh1_extraction_expected=$(cat <<'LEAN'
error: Tactic `assumption` failed

run✝ : {s : WebSocketStd.Client.Slot✝} → WebSocketStd.Client.Command✝ s → WebSocketStd.Client.Result✝ s
⊢ TransportStd.Takeover
LEAN
)

oh1_result_probe=$(cat <<'LEAN'
import StandIn

noncomputable def takeoverViaDispatcher (client : WebSocketStd.Client) :
    TransportStd.Takeover := by
  cases client
  rename_i run
  let carried := run (by constructor!)
  exact carried
LEAN
)

oh1_result_expected=$(cat <<'LEAN'
error: Type mismatch
  carried
has type
  WebSocketStd.Client.Result✝ WebSocketStd.Client.Slot.hooks✝
but is expected to have type
  TransportStd.Takeover
LEAN
)

oh2_safe_definition=$(cat <<'LEAN'
namespace TransportStd

namespace Connection

private inductive Slot where
  | observe
  | act

private inductive Command : Slot → Type where
  | observe : Command .observe
  | act : Command .act

private def Result : Slot → Type
  | .observe => ByteArray
  | .act => IO Unit

private structure Raw where
  socket : Nat

end Connection

def Connection : Type := Nat

namespace Takeover

private inductive Slot where
  | hooks
  | act

private inductive Command : Slot → Type where
  | hooks : Command .hooks
  | act : Command .act

private def Result : Slot → Type
  | .hooks => ByteArray
  | .act => IO Unit

private structure Raw where
  carrier : TransportStd.Connection
  observed : ByteArray

private structure Impl where
  raw : Raw
  state : IO.Ref Nat

end Takeover

structure Takeover where
  private mk ::
  prefetched : ByteArray
  private run : ∀ {s : Takeover.Slot}, Takeover.Command s → Takeover.Result s

private def dispatch (impl : Takeover.Impl) : Takeover :=
  Takeover.mk impl.raw.observed fun {s} _cmd =>
    match s with
    | .hooks => impl.raw.observed
    | .act => do
        let n ← impl.state.get
        impl.state.set (n + 1)

end TransportStd
LEAN
)

oh2_leaky_definition=$(cat <<'LEAN'
namespace TransportStd

namespace Connection

private inductive Slot where
  | observe
  | act

private inductive Command : Slot → Type where
  | observe : Command .observe
  | act : Command .act

private def Result : Slot → Type
  | .observe => ByteArray
  | .act => IO Unit

private structure Raw where
  socket : Nat

end Connection

def Connection : Type := Nat

namespace Takeover

private inductive Slot where
  | leak
  | hooks
  | act

private inductive Command : Slot → Type where
  | leak : Command .leak
  | hooks : Command .hooks
  | act : Command .act

private def Result : Slot → Type
  | .leak => TransportStd.Connection
  | .hooks => ByteArray
  | .act => IO Unit

private structure Raw where
  carrier : TransportStd.Connection
  observed : ByteArray

private structure Impl where
  raw : Raw
  state : IO.Ref Nat

end Takeover

structure Takeover where
  private mk ::
  prefetched : ByteArray
  private run : ∀ {s : Takeover.Slot}, Takeover.Command s → Takeover.Result s

private def dispatch (impl : Takeover.Impl) : Takeover :=
  Takeover.mk impl.raw.observed fun {s} _cmd =>
    match s with
    | .leak => impl.raw.carrier
    | .hooks => impl.raw.observed
    | .act => do
        let n ← impl.state.get
        impl.state.set (n + 1)

end TransportStd
LEAN
)

oh2_extraction_probe=$(cat <<'LEAN'
import StandIn

noncomputable def connectionViaRec (takeover : TransportStd.Takeover) :
    TransportStd.Connection := by
  induction takeover using TransportStd.Takeover.rec
  try clear ‹ByteArray›
  exact ‹TransportStd.Connection›
LEAN
)

oh2_extraction_expected=$(cat <<'LEAN'
error: Tactic `assumption` failed

run✝ : {s : TransportStd.Takeover.Slot✝} → TransportStd.Takeover.Command✝ s → TransportStd.Takeover.Result✝ s
⊢ TransportStd.Connection
LEAN
)

oh2_result_probe=$(cat <<'LEAN'
import StandIn

noncomputable def connectionViaDispatcher (takeover : TransportStd.Takeover) :
    TransportStd.Connection := by
  cases takeover
  rename_i run
  let carried := run (by constructor!)
  exact carried
LEAN
)

oh2_result_expected=$(cat <<'LEAN'
error: Type mismatch
  carried
has type
  TransportStd.Takeover.Result✝ TransportStd.Takeover.Slot.hooks✝
but is expected to have type
  TransportStd.Connection
LEAN
)

oh3_safe_definition=$(cat <<'LEAN'
import Std.Async

namespace TransportStd

namespace Connection

private inductive Slot where
  | hooks
  | act

private inductive Command : Slot → Type where
  | hooks : Command .hooks
  | act : Command .act

private def Result : Slot → Type
  | .hooks => ByteArray
  | .act => IO Unit

private structure Raw where
  socket : Std.Async.TCP.Socket.Client
  observed : ByteArray

private structure Impl where
  raw : Raw
  state : IO.Ref Nat

end Connection

structure Connection where
  private mk ::
  private run : ∀ {s : Connection.Slot}, Connection.Command s → Connection.Result s

private def dispatch (impl : Connection.Impl) : Connection :=
  Connection.mk fun {s} _cmd =>
    match s with
    | .hooks => impl.raw.observed
    | .act => do
        let n ← impl.state.get
        impl.state.set (n + 1)

end TransportStd
LEAN
)

oh3_leaky_definition=$(cat <<'LEAN'
import Std.Async

namespace TransportStd

namespace Connection

private inductive Slot where
  | leak
  | hooks
  | act

private inductive Command : Slot → Type where
  | leak : Command .leak
  | hooks : Command .hooks
  | act : Command .act

private def Result : Slot → Type
  | .leak => Std.Async.TCP.Socket.Client
  | .hooks => ByteArray
  | .act => IO Unit

private structure Raw where
  socket : Std.Async.TCP.Socket.Client
  observed : ByteArray

private structure Impl where
  raw : Raw
  state : IO.Ref Nat

end Connection

structure Connection where
  private mk ::
  private run : ∀ {s : Connection.Slot}, Connection.Command s → Connection.Result s

private def dispatch (impl : Connection.Impl) : Connection :=
  Connection.mk fun {s} _cmd =>
    match s with
    | .leak => impl.raw.socket
    | .hooks => impl.raw.observed
    | .act => do
        let n ← impl.state.get
        impl.state.set (n + 1)

end TransportStd
LEAN
)

oh3_extraction_probe=$(cat <<'LEAN'
import StandIn

noncomputable def socketViaRec (connection : TransportStd.Connection) :
    Std.Async.TCP.Socket.Client := by
  induction connection using TransportStd.Connection.rec
  try clear ‹ByteArray›
  exact ‹Std.Async.TCP.Socket.Client›
LEAN
)

oh3_extraction_expected=$(cat <<'LEAN'
error: Tactic `assumption` failed

run✝ : {s : TransportStd.Connection.Slot✝} → TransportStd.Connection.Command✝ s → TransportStd.Connection.Result✝ s
⊢ Std.Async.TCP.Socket.Client
LEAN
)

oh3_result_probe=$(cat <<'LEAN'
import StandIn

noncomputable def socketViaDispatcher (connection : TransportStd.Connection) :
    Std.Async.TCP.Socket.Client := by
  cases connection
  rename_i run
  let carried := run (by constructor!)
  exact carried
LEAN
)

oh3_result_expected=$(cat <<'LEAN'
error: Type mismatch
  carried
has type
  TransportStd.Connection.Result✝ TransportStd.Connection.Slot.hooks✝
but is expected to have type
  Std.Async.TCP.Socket.Client
LEAN
)

check_nominal_stand_in OH1 "$oh1_safe_definition" "$oh1_extraction_probe" \
  "$oh1_extraction_expected" "$oh1_result_probe" "$oh1_result_expected" \
  "$oh1_leaky_definition"

check_nominal_stand_in OH2 "$oh2_safe_definition" "$oh2_extraction_probe" \
  "$oh2_extraction_expected" "$oh2_result_probe" "$oh2_result_expected" \
  "$oh2_leaky_definition"

check_nominal_stand_in OH3 "$oh3_safe_definition" "$oh3_extraction_probe" \
  "$oh3_extraction_expected" "$oh3_result_probe" "$oh3_result_expected" \
  "$oh3_leaky_definition"

# ---- Independent production extraction probes.
#
# Each of the twelve forms is its own compiled module and its own assertion.
# On the fixed representation each is refused with its handle's pinned
# dispatcher-only diagnostic; on the base structure each is accepted, which is
# the contract's red.

check_extraction_probe OH1.rec check/contracts/ClientExtraction.lean rec \
  "$oh1_extraction_expected"

check_extraction_probe OH1.casesOn check/contracts/ClientExtraction.lean casesOn \
  "$oh1_extraction_expected"

check_extraction_probe OH1.recOn check/contracts/ClientExtraction.lean recOn \
  "$oh1_extraction_expected"

check_extraction_probe OH1.cases check/contracts/ClientExtraction.lean cases \
  "$oh1_extraction_expected"

check_extraction_probe OH2.rec check/contracts/TakeoverExtraction.lean rec \
  "$oh2_extraction_expected"

check_extraction_probe OH2.casesOn check/contracts/TakeoverExtraction.lean casesOn \
  "$oh2_extraction_expected"

check_extraction_probe OH2.recOn check/contracts/TakeoverExtraction.lean recOn \
  "$oh2_extraction_expected"

check_extraction_probe OH2.cases check/contracts/TakeoverExtraction.lean cases \
  "$oh2_extraction_expected"

check_extraction_probe OH3.rec check/contracts/ConnectionExtraction.lean rec \
  "$oh3_extraction_expected"

check_extraction_probe OH3.casesOn check/contracts/ConnectionExtraction.lean casesOn \
  "$oh3_extraction_expected"

check_extraction_probe OH3.recOn check/contracts/ConnectionExtraction.lean recOn \
  "$oh3_extraction_expected"

check_extraction_probe OH3.cases check/contracts/ConnectionExtraction.lean cases \
  "$oh3_extraction_expected"

# ---- OH1 inventory: generated declaration candidates on `WebSocketStd.Client`.

check_inventory_probe OH1.below check/contracts/ClientExtraction.lean below \
  'error(lean.unknownIdentifier): Unknown constant `WebSocketStd.Client.below`'

check_inventory_probe OH1.brecOn check/contracts/ClientExtraction.lean brecOn \
  'error(lean.unknownIdentifier): Unknown constant `WebSocketStd.Client.brecOn`'

check_inventory_probe OH1.binductionOn check/contracts/ClientExtraction.lean binductionOn \
  'error(lean.unknownIdentifier): Unknown constant `WebSocketStd.Client.binductionOn`'

check_inventory_probe OH1.noConfusion check/contracts/ClientExtraction.lean noConfusion \
  'error(lean.unknownIdentifier): Unknown constant `WebSocketStd.Client.noConfusion`' \
  'error: Type mismatch
  WebSocketStd.Client.noConfusion ⋯
has type
  WebSocketStd.Client.noConfusionType TransportStd.Takeover client client
but is expected to have type
  TransportStd.Takeover'

check_inventory_probe OH1.noConfusionType check/contracts/ClientExtraction.lean noConfusionType \
  'error(lean.unknownIdentifier): Unknown constant `WebSocketStd.Client.noConfusionType`' \
  'error: Type mismatch
  WebSocketStd.Client.noConfusionType TransportStd.Takeover client client
has type
  Type
of sort `Type 1` but is expected to have type
  TransportStd.Takeover
of sort `Type`'

check_inventory_probe OH1.ctorIdx check/contracts/ClientExtraction.lean ctorIdx \
  'error(lean.unknownIdentifier): Unknown constant `WebSocketStd.Client.ctorIdx`' \
  'error: Type mismatch
  client.ctorIdx
has type
  Nat
but is expected to have type
  TransportStd.Takeover'

check_inventory_probe OH1._sizeOf_1 check/contracts/ClientExtraction.lean _sizeOf_1 \
  'error(lean.unknownIdentifier): Unknown constant `WebSocketStd.Client._sizeOf_1`' \
  'error: Type mismatch
  client._sizeOf_1
has type
  Nat
but is expected to have type
  TransportStd.Takeover'

check_inventory_probe OH1._sizeOf_inst check/contracts/ClientExtraction.lean _sizeOf_inst \
  'error(lean.unknownIdentifier): Unknown constant `WebSocketStd.Client._sizeOf_inst`' \
  'error: Type mismatch
  WebSocketStd.Client._sizeOf_inst
has type
  SizeOf WebSocketStd.Client
but is expected to have type
  TransportStd.Takeover'

check_inventory_probe OH1.mk check/contracts/ClientExtraction.lean mk \
  'error(lean.unknownIdentifier): Unknown constant `WebSocketStd.Client.mk`'

# ---- OH2 inventory: generated declaration candidates on `TransportStd.Takeover`.

check_inventory_probe OH2.below check/contracts/TakeoverExtraction.lean below \
  'error(lean.unknownIdentifier): Unknown constant `TransportStd.Takeover.below`'

check_inventory_probe OH2.brecOn check/contracts/TakeoverExtraction.lean brecOn \
  'error(lean.unknownIdentifier): Unknown constant `TransportStd.Takeover.brecOn`'

check_inventory_probe OH2.binductionOn check/contracts/TakeoverExtraction.lean binductionOn \
  'error(lean.unknownIdentifier): Unknown constant `TransportStd.Takeover.binductionOn`'

check_inventory_probe OH2.noConfusion check/contracts/TakeoverExtraction.lean noConfusion \
  'error(lean.unknownIdentifier): Unknown constant `TransportStd.Takeover.noConfusion`' \
  'error: Type mismatch
  TransportStd.Takeover.noConfusion ⋯
has type
  TransportStd.Takeover.noConfusionType TransportStd.Connection takeover takeover
but is expected to have type
  TransportStd.Connection'

check_inventory_probe OH2.noConfusionType check/contracts/TakeoverExtraction.lean noConfusionType \
  'error(lean.unknownIdentifier): Unknown constant `TransportStd.Takeover.noConfusionType`' \
  'error: Type mismatch
  TransportStd.Takeover.noConfusionType TransportStd.Connection takeover takeover
has type
  Type
of sort `Type 1` but is expected to have type
  TransportStd.Connection
of sort `Type`'

check_inventory_probe OH2.ctorIdx check/contracts/TakeoverExtraction.lean ctorIdx \
  'error(lean.unknownIdentifier): Unknown constant `TransportStd.Takeover.ctorIdx`' \
  'error: Type mismatch
  takeover.ctorIdx
has type
  Nat
but is expected to have type
  TransportStd.Connection'

check_inventory_probe OH2._sizeOf_1 check/contracts/TakeoverExtraction.lean _sizeOf_1 \
  'error(lean.unknownIdentifier): Unknown constant `TransportStd.Takeover._sizeOf_1`' \
  'error: Type mismatch
  takeover._sizeOf_1
has type
  Nat
but is expected to have type
  TransportStd.Connection'

check_inventory_probe OH2._sizeOf_inst check/contracts/TakeoverExtraction.lean _sizeOf_inst \
  'error(lean.unknownIdentifier): Unknown constant `TransportStd.Takeover._sizeOf_inst`' \
  'error: Type mismatch
  TransportStd.Takeover._sizeOf_inst
has type
  SizeOf TransportStd.Takeover
but is expected to have type
  TransportStd.Connection'

check_inventory_probe OH2.mk check/contracts/TakeoverExtraction.lean mk \
  'error(lean.unknownIdentifier): Unknown constant `TransportStd.Takeover.mk`'

# ---- OH3 inventory: generated declaration candidates on `TransportStd.Connection`.

check_inventory_probe OH3.below check/contracts/ConnectionExtraction.lean below \
  'error(lean.unknownIdentifier): Unknown constant `TransportStd.Connection.below`'

check_inventory_probe OH3.brecOn check/contracts/ConnectionExtraction.lean brecOn \
  'error(lean.unknownIdentifier): Unknown constant `TransportStd.Connection.brecOn`'

check_inventory_probe OH3.binductionOn check/contracts/ConnectionExtraction.lean binductionOn \
  'error(lean.unknownIdentifier): Unknown constant `TransportStd.Connection.binductionOn`'

check_inventory_probe OH3.noConfusion check/contracts/ConnectionExtraction.lean noConfusion \
  'error(lean.unknownIdentifier): Unknown constant `TransportStd.Connection.noConfusion`' \
  'error: Type mismatch
  TransportStd.Connection.noConfusion ⋯
has type
  TransportStd.Connection.noConfusionType Std.Async.TCP.Socket.Client connection connection
but is expected to have type
  Std.Async.TCP.Socket.Client'

check_inventory_probe OH3.noConfusionType check/contracts/ConnectionExtraction.lean noConfusionType \
  'error(lean.unknownIdentifier): Unknown constant `TransportStd.Connection.noConfusionType`' \
  'error: Type mismatch
  TransportStd.Connection.noConfusionType Std.Async.TCP.Socket.Client connection connection
has type
  Type
of sort `Type 1` but is expected to have type
  Std.Async.TCP.Socket.Client
of sort `Type`'

check_inventory_probe OH3.ctorIdx check/contracts/ConnectionExtraction.lean ctorIdx \
  'error(lean.unknownIdentifier): Unknown constant `TransportStd.Connection.ctorIdx`' \
  'error: Type mismatch
  connection.ctorIdx
has type
  Nat
but is expected to have type
  Std.Async.TCP.Socket.Client'

check_inventory_probe OH3._sizeOf_1 check/contracts/ConnectionExtraction.lean _sizeOf_1 \
  'error(lean.unknownIdentifier): Unknown constant `TransportStd.Connection._sizeOf_1`' \
  'error: Type mismatch
  connection._sizeOf_1
has type
  Nat
but is expected to have type
  Std.Async.TCP.Socket.Client'

check_inventory_probe OH3._sizeOf_inst check/contracts/ConnectionExtraction.lean _sizeOf_inst \
  'error(lean.unknownIdentifier): Unknown constant `TransportStd.Connection._sizeOf_inst`' \
  'error: Type mismatch
  TransportStd.Connection._sizeOf_inst
has type
  SizeOf TransportStd.Connection
but is expected to have type
  Std.Async.TCP.Socket.Client'

check_inventory_probe OH3.mk check/contracts/ConnectionExtraction.lean mk \
  'error(lean.unknownIdentifier): Unknown constant `TransportStd.Connection.mk`'

if [[ $failures -ne 0 ]]; then
  printf 'handle-capability contract failed: %d check(s) did not hold\n' "$failures" >&2
  exit 1
fi

if [[ $inventory_divergences -ne 0 ]]; then
  printf 'handle-capability contract holds; %d generated declaration candidate(s) remain present but non-extractive (inventory, not extraction)\n' \
    "$inventory_divergences"
  exit 0
fi

printf 'handle-capability contract holds\n'
