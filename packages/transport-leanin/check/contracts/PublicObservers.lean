/-
  The positive consumer for the opaque connection handle.

  A downstream module must still reach the documented read-only observations of a live stream and a
  taken carrier at their public dotted names and current result types: `Stream.response` reports the
  final response head, and `Takeover.prefetched` reports the leading bytes the takeover already
  read. Each definition pins the observation's exact type, so a removed, renamed, or re-typed
  observation fails this file rather than passing as a bare name lookup.
-/
import TransportLeanin

namespace OpaquePublicObservers

/-- A live stream still reports its final response head. -/
def responseObservation (stream : TransportLeanin.Stream) : Http.StreamResponse :=
  TransportLeanin.Stream.response stream

/-- A taken carrier still reports the leading bytes it already read. -/
def prefetchedObservation (takeover : TransportLeanin.Takeover) : ByteArray :=
  TransportLeanin.Takeover.prefetched takeover

end OpaquePublicObservers
