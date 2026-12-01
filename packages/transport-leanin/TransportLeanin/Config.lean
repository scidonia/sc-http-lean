/-
  What one exchange is told about its response bounds, its reads, and its TLS verification.

  There is no switch that disables certificate verification: the shared `Tls.Session` verifies the
  chain and the peer name, and this adapter exposes only the trust anchor and the ALPN offer it
  adds to that verification. A missing or failing anchor is a typed TLS refusal, never a silent
  downgrade.
-/
import Http.Wire.Types
import LeanIn.Runtime.Clock
import LeanIn.Task.Basic

namespace TransportLeanin

/-- The bounds, read geometry, and TLS inputs of one exchange. -/
structure Config where
  /-- The head and trailer bounds the engine enforces while decoding the response. -/
  limits : Http.Wire.Limits := {}
  /-- The most plaintext bytes one TLS session read asks for. An `https` exchange refuses a zero
  value with `Error.invalidRecvChunkSize` before connecting; plain HTTP is not governed by it. -/
  recvChunkSize : UInt64 := 65536
  /-- The total deadline for establishing the TCP connection. -/
  connectTimeout : Std.Time.Millisecond.Offset := Std.Time.Millisecond.Offset.ofNat 10000
  /-- A certificate-authority file added to the platform trust store. Verification itself cannot
  be turned off. -/
  caFile : Option String := none
  /-- The ALPN protocols offered on an `https` exchange, in preference order. The session sends
  them in this order and the adapter does not reorder them. -/
  tlsAlpn : Array String := #["http/1.1"]
deriving Repr, BEq

/-- The runtime seams, cancellation token, and read bound one exchange runs under.

The caller supplies the hooks and the clock: the adapter reads no clock of its own for a response.
`readDeadline` is a relative bound on each carrier read rather than a total exchange budget, so time
an exchange spends between reads does not count against a read that has not started. A bound that
expires and a stop that is set are separate values, and the adapter feeds them to the engine as the
engine's own `.deadline` and `.cancel` inputs rather than folding either into an end of input. -/
structure Controls where
  /-- The caller's runtime hooks. Every carrier read is attributed to them. -/
  hooks : LeanIn.Runtime.Hooks
  /-- The caller's clock. Every carrier read's relative bound is measured on it. -/
  clock : LeanIn.Runtime.Clock
  /-- The caller's cancellation token. Setting it stops a parked carrier read as a cancellation,
  not as a peer close. -/
  stop : LeanIn.Task.Task Unit
  /-- The relative bound on each carrier read. `none` means a read waits with no bound. -/
  readDeadline : Option Std.Time.Millisecond.Offset := none

namespace Controls

/-- Controls over the caller's own hooks and clock, with a stop token nobody sets and no read
bound. The hooks and clock are the caller's; this constructs neither. -/
def withoutStop (hooks : LeanIn.Runtime.Hooks) (clock : LeanIn.Runtime.Clock) : IO Controls := do
  let cell ← LeanIn.Task.Join.new
  let token ← LeanIn.Task.Cancel.new
  return { hooks := hooks, clock := clock, stop := ⟨cell, token⟩ }

end Controls

end TransportLeanin
