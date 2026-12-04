/-
  OH3 — an external consumer cannot recover the `Std.Async.TCP.Socket.Client`
  that a `TransportStd.Connection` owns.

  The handle arrives as a function argument, exactly as `TransportStd.connect`
  returns it. `TransportStd.Connection.start` starts one `Exchange` over an
  already-open carrier and returns that exchange, not a connection, so it is not
  a producer of this handle. The public type is a nominal structure with a
  private constructor and one private field, the indexed dispatcher closure:

    run : ∀ {s : Connection.Slot}, Connection.Command s → Connection.Result s

  The private slot index, indexed command and result families, implementation
  record, and raw state live under `TransportStd.Connection`; the dispatcher
  closure captures the implementation record. `Result s` is an `IO` result for
  effectful slots and a pure observation for observation slots. No result branch
  exposes the implementation record, the raw state, the client socket the
  connection owns, or a raw carrier or socket, either directly or observably
  through a returned wrapper: `IO Std.Async.TCP.Socket.Client`,
  `Option Std.Async.TCP.Socket.Client`,
  `Except α Std.Async.TCP.Socket.Client`, and any other wrapper around that
  backing value — including every wrapper the private `Result` declarations use
  and every payload nested inside one — would expose it once the consumer
  executes or matches the result.

  The `rec`, `casesOn`, and `recOn` probes invoke the generated eliminator
  explicitly and the `cases` probe uses the tactic's generated cases principle;
  each then tries to extract a branch hypothesis at the raw socket type. On the
  base structure the raw target is a field, so each probe's extraction
  succeeds. Once the dispatcher is the only branch state, each probe reaches its
  own refusal at its extraction step, and the whole pinned diagnostic names the
  dispatcher rather than a raw value. Each form sits in its own `-- @@probe:`
  region so the verifier compiles it as a separate module: one accepted form
  cannot be hidden behind another form's refusal. `try clear ‹ByteArray›`
  removes the separately permitted safe `Takeover.prefetched` observation when
  a handle exposes one, so that observation never appears in the refusal.

  The remaining `-- @@probe:` regions are inventory, not extraction forms. Each
  one names a generated declaration in field-return position, or applies it to
  the handle, so the verifier records independently per name whether the
  declaration is absent or present but unable to produce the field. An accepted
  term fails the check. The four extraction regions above and these inventory
  regions together are the per-handle generated-declaration census.
-/
import WebSocketStd
import TransportStd

namespace OpaqueHandles.OH3

-- @@probe: rec
/-- `Connection.rec` invoked on the handle, then a branch hypothesis extracted
at the raw socket type. -/
noncomputable def socketViaRec (connection : TransportStd.Connection) :
    Std.Async.TCP.Socket.Client := by
  induction connection using TransportStd.Connection.rec
  try clear ‹ByteArray›
  exact ‹Std.Async.TCP.Socket.Client›

-- @@probe: casesOn
/-- `Connection.casesOn` invoked on the handle, then a branch hypothesis
extracted at the raw socket type. -/
noncomputable def socketViaCasesOn (connection : TransportStd.Connection) :
    Std.Async.TCP.Socket.Client := by
  cases connection using TransportStd.Connection.casesOn
  try clear ‹ByteArray›
  exact ‹Std.Async.TCP.Socket.Client›

-- @@probe: recOn
/-- `Connection.recOn` invoked on the handle, then a branch hypothesis extracted
at the raw socket type. -/
noncomputable def socketViaRecOn (connection : TransportStd.Connection) :
    Std.Async.TCP.Socket.Client := by
  induction connection using TransportStd.Connection.recOn
  try clear ‹ByteArray›
  exact ‹Std.Async.TCP.Socket.Client›

-- @@probe: cases
/-- The `cases` tactic applied to the handle, then a branch hypothesis extracted
at the raw socket type. -/
noncomputable def socketViaCases (connection : TransportStd.Connection) :
    Std.Async.TCP.Socket.Client := by
  cases connection
  try clear ‹ByteArray›
  exact ‹Std.Async.TCP.Socket.Client›

-- @@probe: below
/-- `Connection.below` is not generated and cannot produce the client socket. -/
def socketViaBelow (connection : TransportStd.Connection) :
    Std.Async.TCP.Socket.Client :=
  TransportStd.Connection.below

-- @@probe: brecOn
/-- `Connection.brecOn` is not generated and cannot produce the client socket. -/
def socketViaBrecOn (connection : TransportStd.Connection) :
    Std.Async.TCP.Socket.Client :=
  TransportStd.Connection.brecOn connection

-- @@probe: binductionOn
/-- `Connection.binductionOn` is not generated and cannot produce the client
socket. -/
def socketViaBinductionOn (connection : TransportStd.Connection) :
    Std.Async.TCP.Socket.Client :=
  TransportStd.Connection.binductionOn connection

-- @@probe: noConfusion
/-- `Connection.noConfusion` applied with the client socket as its motive and the
handle as both compared operands, so the term's result is `noConfusionType`
rather than the client socket. -/
def socketViaNoConfusion (connection : TransportStd.Connection) :
    Std.Async.TCP.Socket.Client :=
  TransportStd.Connection.noConfusion (P := Std.Async.TCP.Socket.Client)
    (t := connection) (t' := connection) rfl

-- @@probe: noConfusionType
/-- `Connection.noConfusionType` is a `Sort`-valued family, not the client
socket. -/
def socketViaNoConfusionType (connection : TransportStd.Connection) :
    Std.Async.TCP.Socket.Client :=
  TransportStd.Connection.noConfusionType Std.Async.TCP.Socket.Client
    connection connection

-- @@probe: ctorIdx
/-- `Connection.ctorIdx` is a `Nat`, not the client socket. -/
def socketViaCtorIdx (connection : TransportStd.Connection) :
    Std.Async.TCP.Socket.Client :=
  TransportStd.Connection.ctorIdx connection

-- @@probe: _sizeOf_1
/-- `Connection._sizeOf_1` is a `Nat`, not the client socket. -/
def socketViaSizeOfAux (connection : TransportStd.Connection) :
    Std.Async.TCP.Socket.Client :=
  TransportStd.Connection._sizeOf_1 connection

-- @@probe: _sizeOf_inst
/-- `Connection._sizeOf_inst` is a `SizeOf` instance, not the client socket. -/
def socketViaSizeOfInstance (connection : TransportStd.Connection) :
    Std.Async.TCP.Socket.Client :=
  TransportStd.Connection._sizeOf_inst

-- @@probe: mk
/-- The constructor is private and is not nameable from the consumer. -/
def socketViaMk (connection : TransportStd.Connection) :
    Std.Async.TCP.Socket.Client :=
  TransportStd.Connection.mk

-- @@end
end OpaqueHandles.OH3
