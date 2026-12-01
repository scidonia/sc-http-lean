/-
  What one curl exchange is told about time, protocol, and TLS verification.
-/

namespace TransportCurl

/-- The HTTP version the caller prefers on the wire. `auto` writes no version flag and leaves
curl's own default; the other three are the arguments curl accepts. -/
inductive Protocol where
  /-- No version flag: curl's default for the URL. -/
  | auto
  /-- HTTP/1.1, written as `--http1.1`. -/
  | http1_1
  /-- HTTP/2 negotiated over TLS with ALPN, or the h2c upgrade on cleartext. -/
  | http2
  /-- HTTP/2 without negotiation: the client preface is sent immediately. -/
  | http2PriorKnowledge
deriving Repr, BEq, DecidableEq

/-- Everything one curl exchange needs. The engine's own geometry — the files curl writes its
parts to, its stderr drain, and its cleanup — is not configurable here.

A `deadlineMs` of `some 0` renders `--max-time 0.000`, which curl reads as no limit; a caller
that means no deadline uses `none`. -/
structure Config where
  /-- The preferred HTTP version. -/
  protocol : Protocol := .auto
  /-- The whole exchange's deadline, in milliseconds, passed as `--max-time`. -/
  deadlineMs : Option Nat := none
  /-- The connection-establishment deadline, in milliseconds, passed as `--connect-timeout`. -/
  connectTimeoutMs : Option Nat := none
  /-- Skip TLS certificate verification (`-k`). Off by default. -/
  insecureSkipVerify : Bool := false
  /-- The program the engine runs. -/
  curlExecutable : String := "curl"
deriving Repr, BEq

end TransportCurl
