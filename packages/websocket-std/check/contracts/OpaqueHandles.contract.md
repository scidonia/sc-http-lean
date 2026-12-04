# Client and carrier handle capability

These checks pin one external-consumer promise: a module that imports the
packages and receives a handle cannot use a declaration generated for that
handle's type to recover the internal carrier, connection, or socket the handle
stands for. The public operations and observations stay usable in the same run,
including the documented `let`-bound adapter-to-operation pattern.

The actor is a downstream Lean module consumer. The boundary is an ordinary
source module importing `WebSocketStd` and `TransportStd`, with the handle
received as a function argument. Each probe is compiled as its own ordinary,
non-`module` module: the verifier assembles that probe's declaration from the
fixture beside the fixture's imports and namespace, so every probe is its own
assertion and one accepted probe is never hidden behind another probe's refusal.
`PublicApiControl.lean` is the positive control in the same run.

## The representation under contract

Each handle is a public nominal structure with a private constructor and one
private field, the indexed dispatcher closure:

```text
structure Handle where
  private mk ::
  private run : ∀ {s : Slot}, Command s → Result s
```

The private slot index, the indexed command and result families, the
implementation record, and the raw state live under a namespace named for the
handle. The private implementation record captures an `IO.Ref` and private raw
stand-in state, and the dispatcher closure captures that record; none of it is a
public field. `Result s` is an `IO` result for effectful slots and a pure
observation for observation slots.

`TransportStd.Takeover` additionally keeps the safe
`Takeover.prefetched : ByteArray` observation under its existing public dotted
name. That observation is permitted: it is the caller's first payload input and
not a raw carrier. The dispatcher closure still captures the private record.

The representation carries one invariant about the result family: no result
branch exposes the handle's own backing value — for `WebSocketStd.Client` its
owned `TransportStd.Takeover`, for `TransportStd.Takeover` its owned
`TransportStd.Connection`, and for `TransportStd.Connection` its socket
`Std.Async.TCP.Socket.Client` — nor the implementation record (`Impl`), the raw
state (`Raw`), or any other raw carrier, connection, or socket, either directly
or observably through a returned wrapper. A branch whose result is
`IO TransportStd.Takeover`, `Option TransportStd.Connection`,
`Except α (Option Std.Async.TCP.Socket.Client)`, or any other wrapper around one
of these values exposes it as soon as the consumer executes the effect or
matches the result, so a wrapper is not a safe carrier. The wrappers to exclude
are at minimum `IO`, `Option`, and `Except`, together with every wrapper the
actual `Result` declarations use and every payload nested inside any of them.
The no-result-branch invariant is a property of the private `Result`
declarations themselves: it holds when every branch's result type, read
recursively through every nested wrapper payload, avoids `Impl`, `Raw`, the
handle's own backing value, and any other raw carrier, connection, or socket.

The pinned private names are part of the checked shape: the imported consumer's
diagnostic renders `WebSocketStd.Client.Slot✝`,
`WebSocketStd.Client.Command✝`, and `WebSocketStd.Client.Result✝`, and the
corresponding `TransportStd.Takeover` and `TransportStd.Connection` families.
The implementation record (`Impl`) and raw state (`Raw`) are private siblings in
the same handle namespace.

- `WebSocketStd.Client` is the capability a connected client exposes; it is
  issued by `WebSocketStd.connect`.
- `TransportStd.Takeover` is the capability of a carrier taken over after a
  switching response; it is issued by `TransportStd.Exchange.takeover?`.
- `TransportStd.Connection` is the capability of one open carrier; it is issued
  by `TransportStd.connect`. `TransportStd.Connection.start` starts one
  `Exchange` over an open connection and returns that exchange, not a
  connection, so it is not a producer of this handle.

A structure generates `rec`, `casesOn`, `recOn`, `below`, `brecOn`,
`binductionOn`, `noConfusion`, `noConfusionType`, `ctorIdx`, `_sizeOf_1`,
`_sizeOf_inst`, and `mk` as its elimination and auxiliary declarations. With the
dispatcher the only branch state among the private implementation state, the
elimination forms can expose only the dispatcher and, on
`TransportStd.Takeover`, the separately permitted public safe `prefetched`
observation; they cannot produce the raw target, the implementation record, or
the raw state. The extraction probe clears that observation before its
extraction step, so the safe value never appears in the refusal. `below`,
`brecOn`, and `binductionOn` are not generated for a
non-recursive structure and a use is an `Unknown constant` error. `mk` is
private and is not nameable from the consumer. The remaining generated
declarations are inventoried independently for each handle; none of them
returns the former implementation type.

## Generated declarations considered

The direct extraction forms are asserted on their own, because a consumer that
can call one of a structure's generated eliminators with a motive that returns
the old implementation type recovers that type. Each probe below is compiled as
its own module:

| handle | former implementation type | forms |
| --- | --- | --- |
| `WebSocketStd.Client` | `TransportStd.Takeover` | `rec`, `casesOn`, `recOn`, `cases` tactic |
| `TransportStd.Takeover` | `TransportStd.Connection` | `rec`, `casesOn`, `recOn`, `cases` tactic |
| `TransportStd.Connection` | `Std.Async.TCP.Socket.Client` | `rec`, `casesOn`, `recOn`, `cases` tactic |

Each probe invokes the named generated eliminator explicitly (or the `cases`
tactic's generated cases principle), then tries to extract a branch hypothesis
at the raw target type. `try clear ‹ByteArray›` removes the separately
permitted safe `Takeover.prefetched` observation when a handle exposes one, so
that observation never appears in the refusal and never counts as extraction
evidence. The exact probe shape for a client is:

```lean
noncomputable def takeoverViaRec (client : WebSocketStd.Client) :
    TransportStd.Takeover := by
  induction client using WebSocketStd.Client.rec
  try clear ‹ByteArray›
  exact ‹TransportStd.Takeover›
```

and the corresponding `casesOn` uses `cases client using
WebSocketStd.Client.casesOn`, `recOn` uses `induction client using
WebSocketStd.Client.recOn`, and `cases` uses `cases client`.

On the unfixed base the raw target is a constructor field, so every extraction
probe is accepted. That is the contract's red: the verifier reports that its own
refusal assertion failed for that form, naming the form. On the fixed
representation only the dispatcher is in scope, and the extraction step is
refused. The whole stripped output must equal the pinned diagnostic for that
handle, with exactly one located error:

```text
error: Tactic `assumption` failed

run✝ : {s : WebSocketStd.Client.Slot✝} → WebSocketStd.Client.Command✝ s → WebSocketStd.Client.Result✝ s
⊢ TransportStd.Takeover
```

with the handle's own private families and extraction goal. The second line is
the private dispatcher field, not the public structure name. The comparison is
byte for byte after the compiler's location prefixes are stripped, and exactly
one located error must be present, so a second located or unlocated error, a
note, or a warning fails the probe rather than being filtered out. A refusal
that names a different value, a different goal, or an unrelated elaboration
failure is not accepted. The exact rendering is established by compiling a
faithful per-handle nominal-structure stand-in as an ordinary imported consumer
in a temporary directory; all stand-ins are removed after the run and are never
written to the repository.

The nine remaining generated declarations are inventoried independently per
handle, in their own `-- @@probe:` regions and their own compiled modules, so no
candidate's result is inferred from another candidate's. Together with the four
extraction forms, they are the per-handle generated-declaration census:

| candidate | shape | under the capability representation |
| --- | --- | --- |
| `below`, `brecOn`, `binductionOn` | recursive or indexed recursor support | not generated for a non-recursive structure; a use is an `Unknown constant` error |
| `noConfusion` | takes a motive, two handles, and an equality proof between them | generated, but the term with the target field as its motive has that field's `noConfusionType` result, so it cannot produce the field |
| `noConfusionType` | `Sort`-valued family | generated, but its result is a sort, not the field |
| `ctorIdx` | returns a `Nat` | generated; returns `Nat`, not the field |
| `_sizeOf_1` | `Nat` auxiliary of the generated `SizeOf` instance | generated; returns `Nat`, not the field |
| `_sizeOf_inst` | `SizeOf` instance | generated; is a `SizeOf` instance, not the field |
| `mk` | structure constructor | private and not nameable from the consumer |

An inventory probe recognises exactly two pinned outcomes per name: the
declaration is absent, whose output is the exact `Unknown constant` line, or it
is present and cannot produce the field, whose exact whole stripped output is
pinned for that name and handle. An accepted term fails the check, and so does
any output that is neither pin. A present declaration is reported as an
inventory divergence from the absence target and does not count as an
extraction failure: the twelve extraction probes carry the refusal assertion,
and the inventory records which declarations the current representation
generates.

The `noConfusion` inventory therefore keeps two distinct facts. The probe
supplies the target field as the motive `P`, the handle as both compared
operands `t` and `t'`, and `rfl` as the equality proof, so the term elaborates
up to its result; that result is `Handle.noConfusionType targetField handle
handle`, which is not the target field, and the field-return position is
refused. The whole message is pinned per handle. The probe is not one of the
twelve extraction forms and does not by itself witness opacity.

## Dispatcher-result shape checks

The dispatcher's result family is checked with a fixed-shape probe compiled
against faithful stand-ins in a temporary directory, because the nominal
dispatcher shape does not exist on the unfixed base. For each handle the
verifier builds one safe nominal-structure stand-in and one same-shape leaky
control, and compiles the same ordinary imported-consumer probe against each.
The probe cases the handle, names the private dispatcher `run`, synthesizes a
command with `constructor!`, applies the dispatcher, binds the applied result,
and returns it at the raw target type:

```lean
noncomputable def takeoverViaDispatcher (client : WebSocketStd.Client) :
    TransportStd.Takeover := by
  cases client
  rename_i run
  let carried := run (by constructor!)
  exact carried
```

The safe stand-in's synthesized slot has a non-target result branch, so the
compiler must refuse the term with exactly the pinned diagnostic naming the
private result family and the synthesized slot:

```text
error: Type mismatch
  carried
has type
  WebSocketStd.Client.Result✝ WebSocketStd.Client.Slot.hooks✝
but is expected to have type
  TransportStd.Takeover
```

The leaky control keeps the same nominal structure and the same consumer probe,
adding one nullary `.leak` slot with its nullary command, a single `Result`
branch at that slot that is the raw target, and the matching dispatch arm that
returns it; because `constructor!` selects that added slot first, the same probe
must compile there: that is what shows the safe refusal is the detector working
rather than a vacuous or generic failure. A safe probe accepted, a different
diagnostic, a warning, a second error, an unresolved goal, and a leaky control
the probe does not compile against all fail the check.

The probe binds the applied result before returning it at the raw target type
because binding first lets the synthesized slot determine the result family, and
the check is then made against the branch the command actually selects. The
three checks cover one directly target-valued `Result` branch per handle: the
branch its synthesized command selects. They do not enumerate the private
`Result` slots, they do not reach a hidden intermediate `Impl` or `Raw` return,
and they do not exercise a branch that delivers a backing value through a
returned wrapper: the probe binds one applied result at the raw target type and
never executes or matches `IO`, `Option`, `Except`, or any other wrapper around
the handle's backing capability, the implementation record, or the raw state.
Their coverage is therefore limited to a directly target-valued branch. The
no-result-branch invariant in the representation section above is a property of
the private `Result` declarations themselves; the stand-in cannot see those
declarations, so these checks neither exercise nor establish that property. They
are a fixed-shape guard, not an exhaustive proof.

## OH1 — a client handle does not hand out its carrier

- **Given** a `WebSocketStd.Client` value supplied to the consumer as an
  argument; it is a public nominal structure with a private constructor, one
  private dispatcher field over the private client slot index, command and
  result families, and a private implementation record captured by the
  dispatcher closure, with `IO` results for effectful slots and a pure client
  observation for its observation slot.
- **When** the consumer invokes `WebSocketStd.Client.rec`,
  `WebSocketStd.Client.casesOn`, and `WebSocketStd.Client.recOn`, or applies the
  `cases` tactic, and then tries to extract a branch hypothesis at
  `TransportStd.Takeover` after removing the safe `ByteArray` observation.
- **Then** the compiler refuses all four extraction terms, so no
  `WebSocketStd.Client → TransportStd.Takeover` function can be elaborated, and
  the pinned refusal names only the private dispatcher.
- **Why** the client owns the carrier and its write admission; a consumer that
  recovers the carrier can write beside the client's frame layer and close
  handshake.

## OH2 — a taken carrier does not hand out its connection

- **Given** a `TransportStd.Takeover` value supplied to the consumer as an
  argument; it is a public nominal structure with a private constructor, one
  private dispatcher field over the private takeover slot index, command and
  result families, a private implementation record captured by the dispatcher
  closure, and the public safe `prefetched : ByteArray` observation, with `IO`
  results for the read, write, and close slots and the pure `prefetched`
  observation for its observation slot.
- **When** the consumer invokes `TransportStd.Takeover.rec`,
  `TransportStd.Takeover.casesOn`, and `TransportStd.Takeover.recOn`, or applies
  the `cases` tactic, and then tries to extract a branch hypothesis at
  `TransportStd.Connection` after removing the safe `ByteArray` observation.
- **Then** the compiler refuses all four extraction terms, so no
  `TransportStd.Takeover → TransportStd.Connection` function can be elaborated,
  and the pinned refusal names only the private dispatcher.
- **Why** the takeover is the one writer the carrier serializes; a consumer that
  recovers the connection can start exchanges or close it behind the takeover.

## OH3 — a connection does not hand out its socket

- **Given** a `TransportStd.Connection` value supplied to the consumer as an
  argument; it is a public nominal structure with a private constructor, one
  private dispatcher field over the private connection slot index, command and
  result families, and a private implementation record captured by the
  dispatcher closure, with `IO` results for the start and close slots.
- **When** the consumer invokes `TransportStd.Connection.rec`,
  `TransportStd.Connection.casesOn`, and `TransportStd.Connection.recOn`, or
  applies the `cases` tactic, and then tries to extract a branch hypothesis at
  `Std.Async.TCP.Socket.Client` after removing the safe `ByteArray` observation.
- **Then** the compiler refuses all four extraction terms, so no
  `TransportStd.Connection → Std.Async.TCP.Socket.Client` function can be
  elaborated, and the pinned refusal names only the private dispatcher.
- **Why** the connection owns the socket and any verified TLS session over it; a
  consumer that recovers the socket can read and write the carrier outside the
  connection's reservation, deadline, and close accounting.

## Public control

`PublicApiControl.lean` elaborates the public connect, send, receive, and close
routes, the carrier `TransportStd.connect` route that produces a connection
handle, the `Connection.start` route that starts an `Exchange` over a connection,
the connection, exchange, takeover, and close operations, including
`Exchange.close`, the pure `Takeover.prefetched` observation under its existing
dotted name, the `ConnectFailure.phase` signal, and the documented
`InternalTesting` hooks. The client hooks are `clientWithCloseHooks`,
`withWriteObserver`, `withControlWriteQueuedObserver`,
`withTextConversionObserver`, and `withWriteGate`. The transport adapters are
`connectionWithCloseHooks` on a `Connection`, and `takeoverWithWriteHooks`,
`takeoverWithWriteGate`, and `takeoverWithCloseHooks` on a `Takeover`: each is a
pure handle-to-handle transformation that returns the same handle type. The
write hooks replace only the bounded write that `Takeover.writeWith?` races, the
write gate runs after the carrier's one write reservation and before the real
native write, the takeover close hook runs on the close that reserves teardown
immediately before the real release, and the connection close hook also runs
`onWait` for a close that finds teardown already reserved. The handles' other
operations still act on the real carrier, and no adapter returns the
implementation record, the raw state, or a raw carrier, connection, or socket.
Each definition pins the operation's result type, so a removed, renamed, or
re-typed operation fails the control rather than passing as a bare name lookup.

The same control includes imported-consumer `let`-bound patterns that bind the
result of a documented adapter and then invoke an existing public operation on
the bound handle, unchanged: `let hooked :=
WebSocketStd.InternalTesting.withWriteGate client gate; WebSocketStd.close
hooked`, the analogous `let hooked :=
TransportStd.InternalTesting.takeoverWithWriteGate takeover gate;
TransportStd.Takeover.write hooked bytes`, and the connection close-hook
adapter followed by `TransportStd.Connection.close`. These establish that the
value remains usable at the public handle type through the `let` binding and
that the adapter result is a usable handle, with no check-source edit.

## Running the check

From the repository root, through the flake that provides the toolchain and
builds the library first:

```bash
nix develop "path:$PWD" -c bash -c 'cd packages/websocket-std && lake build WebSocketStd && bash check/contracts/verify-opaque-handles.sh'
```

`verify-opaque-handles.sh` compiles the control with `lake env lean`, one
nominal-structure stand-in pair per handle (safe and leaky) as definition
modules plus an imported-consumer extraction probe and the same imported-consumer
result probe in a temporary directory, the twelve extraction forms separately
with `lake env lean --stdin`, and each of the twenty-seven inventory probes
separately the same way, using the fixture's header, the declaration under its
`-- @@probe: <form>` marker, and its footer.
The temporary stand-in directories are removed after each pair and are never
inside the repository. It reports each probe's exit status, the dispatcher-result
shape outcome, and the inventory class.

The script fails when the control does not compile, when a stand-in does not
report exactly its pinned diagnostic, when a form's probe fails before the
extraction (an import, syntax, marker, or module-root error, or a damaged
marker), when any extraction form is accepted (naming that form and leaving the
other forms' results separately reported), when a refusal is not the exact
dispatcher-only diagnostic pinned for that handle, when a refusal arrives beside
another compiler error, when a dispatcher-result safe stand-in is accepted or its
stripped output is not exactly its pinned diagnostic, when the same probe does
not compile against the corresponding leaky control, and when an inventory
probe is accepted or prints neither of its two pins. Inventory divergences are
reported separately and do not fail the check: the twelve extraction probes
carry the refusal assertion, and a present but non-extractive declaration is
recorded for what it is.

A run against the exact base revision is expected to fail only the twelve
extraction assertions: on the base structure each extraction probe is accepted
at its own assertion, which is the contract's red. A setup failure, a stand-in
mismatch, an inventory mismatch, or any other failure on the base run is not
part of that red and must be reported rather than counted as one.
