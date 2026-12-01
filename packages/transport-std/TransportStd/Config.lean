/-
  What one exchange is told about its response bounds, its reads, its deadline and its TLS trust.

  A `Config` carries only what the adapter performs: the engine's head and trailer bounds, the size
  of one parked read, the exchange-wide deadline, the cancellation handle, and the trust an `https`
  exchange verifies against. It carries no timer of its own: the deadline is measured by one
  exchange from the moment it starts, and a cancelled exchange stops at a parked read or at the next
  phase boundary.
-/
import Http.Wire.Types
import Std.Time
import TransportStd.Cancel

namespace TransportStd

/-- The bounds, signals and TLS trust of one exchange.

  No `Repr` or `BEq` instance: `cancel` is a live runtime handle, so a structural comparison of two
  configurations would compare identities rather than parameters. -/
structure Config where
  /-- The head and trailer bounds the engine enforces while decoding the response. -/
  limits : Http.Wire.Limits := {}
  /-- The most bytes one parked read asks the socket for. -/
  recvChunkSize : UInt64 := 65536
  /-- The exchange-wide deadline, measured from the moment `exchange` starts. A parked read races
  the remaining time, so the deadline is absolute rather than restarted per read. `none` is no
  deadline. -/
  deadline : Option Std.Time.Millisecond.Offset := none
  /-- The cancellation handle a caller fires from another thread or task. `none` is no
  cancellation. -/
  cancel : Option Cancel := none
  /-- The certificate-authority file an `https` exchange adds to the platform trust store. `none`
  trusts only the platform roots. Verification of the peer's certificate is not optional. -/
  tlsCaFile : Option String := none
  /-- The ALPN protocols an `https` exchange offers, in preference order. Empty offers no
  extension, which carries HTTP/1.1 by default. Only an `http/1.1` selection (or no selection) is
  carried; another selection is refused as `Error.alpnMismatch` before the request is written. -/
  tlsAlpn : Array String := #[]

end TransportStd
