/-
  An ordinary downstream consumer attempts to resolve the generated recursor of the public
  `TransportLeanin.Connection` handle.

  The handle stands for the pinned carrier, its origin, and the carrier's mutable exchange
  disposition; none of that is caller-visible, so no generated eliminator may be reachable from
  outside the package. This module resolves `TransportLeanin.Connection.rec` and nothing else.

  On the opaque representation the name is not in the imported environment, so the build is
  refused by exactly the pinned unknown-constant diagnostic. A build that succeeds means the
  eliminator is reachable — the name's type is then printed — and this check reports that.
-/
import TransportLeanin

-- The generated recursor of the public connection handle, named for resolution only.
#check TransportLeanin.Connection.rec
