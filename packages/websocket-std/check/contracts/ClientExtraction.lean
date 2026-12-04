/-
  OH1 — an external consumer cannot recover the `TransportStd.Takeover` that a
  `WebSocketStd.Client` owns.

  The handle arrives as a function argument, exactly as `WebSocketStd.connect`
  returns it. The public type is a nominal structure with a private constructor
  and one private field, the indexed dispatcher closure:

    run : ∀ {s : Client.Slot}, Client.Command s → Client.Result s

  The private slot index, indexed command and result families, implementation
  record, and raw state live under `WebSocketStd.Client`; the dispatcher closure
  captures the implementation record. `Result s` is an `IO` result for effectful
  slots and a pure observation for observation slots. No result branch exposes
  the implementation record, the raw state, the `TransportStd.Takeover`
  capability the client owns, or a raw carrier, connection, or socket, either
  directly or observably through a returned wrapper: `IO TransportStd.Takeover`,
  `Option TransportStd.Takeover`, `Except α TransportStd.Takeover`, and any
  other wrapper around that backing value — including every wrapper the private
  `Result` declarations use and every payload nested inside one — would expose
  it once the consumer executes or matches the result.

  The `rec`, `casesOn`, and `recOn` probes invoke the generated eliminator
  explicitly and the `cases` probe uses the tactic's generated cases principle;
  each then tries to extract a branch hypothesis at the raw target type. On the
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

namespace OpaqueHandles.OH1

-- @@probe: rec
/-- `Client.rec` invoked on the handle, then a branch hypothesis extracted at
the raw carrier type. -/
noncomputable def takeoverViaRec (client : WebSocketStd.Client) :
    TransportStd.Takeover := by
  induction client using WebSocketStd.Client.rec
  try clear ‹ByteArray›
  exact ‹TransportStd.Takeover›

-- @@probe: casesOn
/-- `Client.casesOn` invoked on the handle, then a branch hypothesis extracted at
the raw carrier type. -/
noncomputable def takeoverViaCasesOn (client : WebSocketStd.Client) :
    TransportStd.Takeover := by
  cases client using WebSocketStd.Client.casesOn
  try clear ‹ByteArray›
  exact ‹TransportStd.Takeover›

-- @@probe: recOn
/-- `Client.recOn` invoked on the handle, then a branch hypothesis extracted at
the raw carrier type. -/
noncomputable def takeoverViaRecOn (client : WebSocketStd.Client) :
    TransportStd.Takeover := by
  induction client using WebSocketStd.Client.recOn
  try clear ‹ByteArray›
  exact ‹TransportStd.Takeover›

-- @@probe: cases
/-- The `cases` tactic applied to the handle, then a branch hypothesis extracted
at the raw carrier type. -/
noncomputable def takeoverViaCases (client : WebSocketStd.Client) :
    TransportStd.Takeover := by
  cases client
  try clear ‹ByteArray›
  exact ‹TransportStd.Takeover›

-- @@probe: below
/-- `Client.below` is not generated and cannot produce the carrier handle. -/
def takeoverViaBelow (client : WebSocketStd.Client) :
    TransportStd.Takeover :=
  WebSocketStd.Client.below

-- @@probe: brecOn
/-- `Client.brecOn` is not generated and cannot produce the carrier handle. -/
def takeoverViaBrecOn (client : WebSocketStd.Client) :
    TransportStd.Takeover :=
  WebSocketStd.Client.brecOn client

-- @@probe: binductionOn
/-- `Client.binductionOn` is not generated and cannot produce the carrier handle. -/
def takeoverViaBinductionOn (client : WebSocketStd.Client) :
    TransportStd.Takeover :=
  WebSocketStd.Client.binductionOn client

-- @@probe: noConfusion
/-- `Client.noConfusion` applied with the carrier as its motive and the handle as
both compared operands, so the term's result is `noConfusionType` rather than the
carrier handle. -/
def takeoverViaNoConfusion (client : WebSocketStd.Client) :
    TransportStd.Takeover :=
  WebSocketStd.Client.noConfusion (P := TransportStd.Takeover)
    (t := client) (t' := client) rfl

-- @@probe: noConfusionType
/-- `Client.noConfusionType` is a `Sort`-valued family, not the carrier handle. -/
def takeoverViaNoConfusionType (client : WebSocketStd.Client) :
    TransportStd.Takeover :=
  WebSocketStd.Client.noConfusionType TransportStd.Takeover client client

-- @@probe: ctorIdx
/-- `Client.ctorIdx` is a `Nat`, not the carrier handle. -/
def takeoverViaCtorIdx (client : WebSocketStd.Client) :
    TransportStd.Takeover :=
  WebSocketStd.Client.ctorIdx client

-- @@probe: _sizeOf_1
/-- `Client._sizeOf_1` is a `Nat`, not the carrier handle. -/
def takeoverViaSizeOfAux (client : WebSocketStd.Client) :
    TransportStd.Takeover :=
  WebSocketStd.Client._sizeOf_1 client

-- @@probe: _sizeOf_inst
/-- `Client._sizeOf_inst` is a `SizeOf` instance, not the carrier handle. -/
def takeoverViaSizeOfInstance (client : WebSocketStd.Client) :
    TransportStd.Takeover :=
  WebSocketStd.Client._sizeOf_inst

-- @@probe: mk
/-- The constructor is private and is not nameable from the consumer. -/
def takeoverViaMk (client : WebSocketStd.Client) :
    TransportStd.Takeover :=
  WebSocketStd.Client.mk

-- @@end
end OpaqueHandles.OH1
