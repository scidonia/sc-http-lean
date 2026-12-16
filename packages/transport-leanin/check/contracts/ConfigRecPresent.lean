/-
  The affirmative control for the runtime-handle absence probes.

  `ConnectionRecAbsent.lean`, `StreamRecAbsent.lean`, `TakeoverRecAbsent.lean`,
  `ExchangeRecAbsent.lean`, `OutboundSessionRecAbsent.lean`,
  `OutboundHandleRecAbsent.lean`, and `OutboundDuplexRecAbsent.lean` each require that
  `#check TransportLeanin.<handle>.rec` be refused by
  exactly the unknown-constant diagnostic. That refusal is evidence only if the same `#check`
  resolution succeeds for a generated recursor that is present: a broken import, a mistyped
  namespace, or a resolution mechanism that resolves nothing would fail on a reachable name too.

  `Config` is a public structure of this package, so its generated recursor is in the imported
  environment and this module must compile. It resolves `TransportLeanin.Config.rec` and nothing
  else. The verifier compiles it immediately before each absence probe, in the same invocation, so
  every control and the probe it guards observe one environment.
-/
import TransportLeanin

-- A known-present generated recursor, resolved by the same mechanism as the absence probes.
#check TransportLeanin.Config.rec
