/-
  An ordinary downstream consumer attempts to resolve the generated recursor of the public
  `TransportLeanin.H2.Outbound.DuplexHandle` handle.

  The handle stands for the completion latch, the duplex response queue and the driver closures
  behind it, none of which is caller-visible, so no generated eliminator may be reachable from
  outside the package. This module resolves `TransportLeanin.H2.Outbound.DuplexHandle.rec` and
  nothing else, importing the module directly because the package facade does not re-export it.

  On the opaque representation the name is not in the imported environment, so the build is
  refused by exactly the pinned unknown-constant diagnostic. A build that succeeds means the
  eliminator is reachable — the name's type is then printed — and this check reports that.
-/
import TransportLeanin.H2.Outbound

-- The generated recursor of the public outbound duplex handle, named for resolution only.
#check TransportLeanin.H2.Outbound.DuplexHandle.rec
