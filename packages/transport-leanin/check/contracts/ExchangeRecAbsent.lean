/-
  An ordinary downstream consumer attempts to resolve the generated recursor of the public
  `TransportLeanin.Exchange` handle.

  The handle stands for one early exchange: the carrier claim it holds, the engine state, the
  deferred request body, and the concurrent-send flags behind it are not caller-visible, so no
  generated eliminator may be reachable from outside the package. This module resolves
  `TransportLeanin.Exchange.rec` and nothing else.

  On the opaque representation the name is not in the imported environment, so the build is
  refused by exactly the pinned unknown-constant diagnostic. A build that succeeds means the
  eliminator is reachable — the name's type is then printed — and this check reports that.
-/
import TransportLeanin

-- The generated recursor of the public early-exchange handle, named for resolution only.
#check TransportLeanin.Exchange.rec
