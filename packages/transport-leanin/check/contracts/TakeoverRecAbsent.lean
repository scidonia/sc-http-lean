/-
  An ordinary downstream consumer attempts to resolve the generated recursor of the public
  `TransportLeanin.Takeover` handle.

  The handle stands for a carrier taken over after a switching response: the bytes it already read,
  the retained carrier claim, the link, and the transferred controls behind it are not
  caller-visible, so no generated eliminator may be reachable from outside the package. This
  module resolves `TransportLeanin.Takeover.rec` and nothing else.

  On the opaque representation the name is not in the imported environment, so the build is
  refused by exactly the pinned unknown-constant diagnostic. A build that succeeds means the
  eliminator is reachable — the name's type is then printed — and this check reports that.
-/
import TransportLeanin

-- The generated recursor of the public takeover handle, named for resolution only.
#check TransportLeanin.Takeover.rec
