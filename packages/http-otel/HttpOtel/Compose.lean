/-
Composition of two HTTP telemetry observers.

`compose first second` runs both observers in order for every callback. The header preparation
hooks concatenate the two injected header arrays, first then second. An exception raised by the
first observer propagates unchanged and the second observer is not called for that callback. The
composition does not consult either observer's enabled state, so an application observer still
receives every callback when an adapter observer is disabled.
-/
import Http.Telemetry

namespace HttpOtel

/-- Compose two observers so every callback runs `first` then `second`, and header preparation
concatenates their injected arrays in that order. -/
def compose (first second : Http.Telemetry.Observer) : Http.Telemetry.Observer where
  prepareHop := fun hop request => do
    let firstHeaders ← first.prepareHop hop request
    let secondHeaders ← second.prepareHop hop request
    pure (firstHeaders ++ secondHeaders)
  prepareAttempt := fun attempt request => do
    let firstHeaders ← first.prepareAttempt attempt request
    let secondHeaders ← second.prepareAttempt attempt request
    pure (firstHeaders ++ secondHeaders)
  onClientStart := fun start => do
    first.onClientStart start
    second.onClientStart start
  onAttempt := fun observation => do
    first.onAttempt observation
    second.onAttempt observation
  onPayload := fun observation => do
    first.onPayload observation
    second.onPayload observation
  onRetry := fun observation => do
    first.onRetry observation
    second.onRetry observation
  onRedirect := fun observation => do
    first.onRedirect observation
    second.onRedirect observation
  onClientComplete := fun lifecycle => do
    first.onClientComplete lifecycle
    second.onClientComplete lifecycle
  onServerComplete := fun lifecycle => do
    first.onServerComplete lifecycle
    second.onServerComplete lifecycle

end HttpOtel
