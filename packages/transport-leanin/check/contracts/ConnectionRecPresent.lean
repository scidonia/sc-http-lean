/-
  The affirmative control for the connection handle's absence probe.

  `ConnectionRecAbsent.lean` requires that `#check TransportLeanin.Connection.rec` be refused by
  exactly the unknown-constant diagnostic. That refusal is evidence only if the same `#check`
  resolution succeeds for a generated recursor that is present: a broken import, a mistyped
  namespace, or a resolution mechanism that resolves nothing would fail on a reachable name too.

  `Config` is a public structure of this package, so its generated recursor is in the imported
  environment and this module must compile. It resolves `TransportLeanin.Config.rec` and nothing
  else.
-/
import TransportLeanin

-- A known-present generated recursor, resolved by the same mechanism as the absence probe.
#check TransportLeanin.Config.rec
