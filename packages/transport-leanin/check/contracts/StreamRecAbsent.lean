/-
  An ordinary downstream consumer attempts to resolve the generated recursor of the public
  `TransportLeanin.Stream` handle.

  The handle stands for one live response stream: the carrier claim it holds, the engine state, and
  the exchange's flags behind it are not caller-visible, so no generated eliminator may be
  reachable from outside the package. This module resolves `TransportLeanin.Stream.rec` and
  nothing else.

  On the opaque representation the name is not in the imported environment, so the build is
  refused by exactly the pinned unknown-constant diagnostic. A build that succeeds means the
  eliminator is reachable — the name's type is then printed — and this check reports that.
-/
import TransportLeanin

-- The generated recursor of the public stream handle, named for resolution only.
#check TransportLeanin.Stream.rec
