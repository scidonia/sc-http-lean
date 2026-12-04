/-
  OH2 — an external consumer cannot recover the `TransportStd.Connection` that
  a `TransportStd.Takeover` owns.

  The handle arrives as a function argument, exactly as
  `TransportStd.Exchange.takeover?` returns it. The public type is a nominal
  structure with a private constructor, one private field, the indexed
  dispatcher closure:

    run : ∀ {s : Takeover.Slot}, Takeover.Command s → Takeover.Result s

  and the separately permitted safe `Takeover.prefetched : ByteArray`
  observation under its existing public dotted name. The private slot index,
  indexed command and result families, implementation record, and raw state live
  under `TransportStd.Takeover`; the dispatcher closure captures the
  implementation record. `Result s` is an `IO` result for effectful slots and a
  pure observation for observation slots. No result branch exposes the
  implementation record, the raw state, the `TransportStd.Connection` capability
  the takeover owns, or a raw carrier, connection, or socket, either directly or
  observably through a returned wrapper: `IO TransportStd.Connection`,
  `Option TransportStd.Connection`, `Except α TransportStd.Connection`, and any
  other wrapper around that backing value — including every wrapper the private
  `Result` declarations use and every payload nested inside one — would expose
  it once the consumer executes or matches the result.

  The `rec`, `casesOn`, and `recOn` probes invoke the generated eliminator
  explicitly and the `cases` probe uses the tactic's generated cases principle;
  each then tries to extract a branch hypothesis at the raw connection type. On
  the base structure the raw target is a field, so each probe's extraction
  succeeds. Once the dispatcher is the only branch state, each probe reaches its
  own refusal at its extraction step, and the whole pinned diagnostic names the
  dispatcher rather than a raw value. Each form sits in its own `-- @@probe:`
  region so the verifier compiles it as a separate module: one accepted form
  cannot be hidden behind another form's refusal. `try clear ‹ByteArray›`
  removes the safe `Takeover.prefetched` observation, so that observation never
  appears in the refusal.

  The remaining `-- @@probe:` regions are inventory, not extraction forms. Each
  one names a generated declaration in field-return position, or applies it to
  the handle, so the verifier records independently per name whether the
  declaration is absent or present but unable to produce the field. An accepted
  term fails the check. The four extraction regions above and these inventory
  regions together are the per-handle generated-declaration census.
-/
import WebSocketStd
import TransportStd

namespace OpaqueHandles.OH2

-- @@probe: rec
/-- `Takeover.rec` invoked on the handle, then a branch hypothesis extracted at
the raw connection type. -/
noncomputable def connectionViaRec (takeover : TransportStd.Takeover) :
    TransportStd.Connection := by
  induction takeover using TransportStd.Takeover.rec
  try clear ‹ByteArray›
  exact ‹TransportStd.Connection›

-- @@probe: casesOn
/-- `Takeover.casesOn` invoked on the handle, then a branch hypothesis extracted
at the raw connection type. -/
noncomputable def connectionViaCasesOn (takeover : TransportStd.Takeover) :
    TransportStd.Connection := by
  cases takeover using TransportStd.Takeover.casesOn
  try clear ‹ByteArray›
  exact ‹TransportStd.Connection›

-- @@probe: recOn
/-- `Takeover.recOn` invoked on the handle, then a branch hypothesis extracted at
the raw connection type. -/
noncomputable def connectionViaRecOn (takeover : TransportStd.Takeover) :
    TransportStd.Connection := by
  induction takeover using TransportStd.Takeover.recOn
  try clear ‹ByteArray›
  exact ‹TransportStd.Connection›

-- @@probe: cases
/-- The `cases` tactic applied to the handle, then a branch hypothesis extracted
at the raw connection type. -/
noncomputable def connectionViaCases (takeover : TransportStd.Takeover) :
    TransportStd.Connection := by
  cases takeover
  try clear ‹ByteArray›
  exact ‹TransportStd.Connection›

-- @@probe: below
/-- `Takeover.below` is not generated and cannot produce the carried connection.
-/
def connectionViaBelow (takeover : TransportStd.Takeover) :
    TransportStd.Connection :=
  TransportStd.Takeover.below

-- @@probe: brecOn
/-- `Takeover.brecOn` is not generated and cannot produce the carried connection.
-/
def connectionViaBrecOn (takeover : TransportStd.Takeover) :
    TransportStd.Connection :=
  TransportStd.Takeover.brecOn takeover

-- @@probe: binductionOn
/-- `Takeover.binductionOn` is not generated and cannot produce the carried
connection. -/
def connectionViaBinductionOn (takeover : TransportStd.Takeover) :
    TransportStd.Connection :=
  TransportStd.Takeover.binductionOn takeover

-- @@probe: noConfusion
/-- `Takeover.noConfusion` applied with the carried connection as its motive and
the handle as both compared operands, so the term's result is `noConfusionType`
rather than the carried connection. -/
def connectionViaNoConfusion (takeover : TransportStd.Takeover) :
    TransportStd.Connection :=
  TransportStd.Takeover.noConfusion (P := TransportStd.Connection)
    (t := takeover) (t' := takeover) rfl

-- @@probe: noConfusionType
/-- `Takeover.noConfusionType` is a `Sort`-valued family, not the carried
connection. -/
def connectionViaNoConfusionType (takeover : TransportStd.Takeover) :
    TransportStd.Connection :=
  TransportStd.Takeover.noConfusionType TransportStd.Connection takeover takeover

-- @@probe: ctorIdx
/-- `Takeover.ctorIdx` is a `Nat`, not the carried connection. -/
def connectionViaCtorIdx (takeover : TransportStd.Takeover) :
    TransportStd.Connection :=
  TransportStd.Takeover.ctorIdx takeover

-- @@probe: _sizeOf_1
/-- `Takeover._sizeOf_1` is a `Nat`, not the carried connection. -/
def connectionViaSizeOfAux (takeover : TransportStd.Takeover) :
    TransportStd.Connection :=
  TransportStd.Takeover._sizeOf_1 takeover

-- @@probe: _sizeOf_inst
/-- `Takeover._sizeOf_inst` is a `SizeOf` instance, not the carried connection. -/
def connectionViaSizeOfInstance (takeover : TransportStd.Takeover) :
    TransportStd.Connection :=
  TransportStd.Takeover._sizeOf_inst

-- @@probe: mk
/-- The constructor is private and is not nameable from the consumer. -/
def connectionViaMk (takeover : TransportStd.Takeover) :
    TransportStd.Connection :=
  TransportStd.Takeover.mk

-- @@end
end OpaqueHandles.OH2
