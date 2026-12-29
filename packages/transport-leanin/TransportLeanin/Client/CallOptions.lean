/-
  Additive per-call client options and conversion of the ambient LeanIn `Task.Local` trace
  context into the seam's `Http.Telemetry.TraceContext`.
-/
import Http.Telemetry
import LeanIn.Task.Basic
import LeanIn.TraceContext

namespace TransportLeanin.Client

/-- Additive per-call client options. `parent` is an explicit trace parent that takes precedence
over the ambient task-local parent; `destinationRole` is an optional bounded logical destination
role. Both default to inert values. -/
structure CallOptions where
  parent : Option Http.Telemetry.TraceContext := none
  destinationRole : Option Http.Telemetry.DestinationRole := none
deriving Repr, BEq

/-- Convert the ambient LeanIn `Task.Local` trace context, preferring the typed `traceContext`
and falling back to the legacy `trace` string only when the typed value is absent. -/
def parentOfLocal (loc : LeanIn.Task.Local) : Option Http.Telemetry.TraceContext :=
  if !loc.traceContext.isAbsent then
    match LeanIn.TraceContext.formatTraceparent loc.traceContext with
    | some traceparent =>
        Http.Telemetry.TraceContext.parse? traceparent
          (if loc.traceContext.traceState.isEmpty then none
           else some loc.traceContext.traceState)
    | none => none
  else if !loc.trace.isEmpty then
    Http.Telemetry.TraceContext.parse? loc.trace
  else none

/-- Resolve the call parent with precedence `explicit > ambient > none` by reading the ambient
task-local inside the current `Task.Async` entry. -/
def captureParent (options : CallOptions) :
    LeanIn.Task.Async (Option Http.Telemetry.TraceContext) := do
  let loc ← LeanIn.Task.Async.«local»
  pure (match options.parent with
    | some parent => some parent
    | none => parentOfLocal loc)

end TransportLeanin.Client
