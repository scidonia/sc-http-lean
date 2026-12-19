/-
  Connection and client configuration for the LeanIn client facade.

  `PoolKey` is the compatibility key an `OriginPool` entry is shared by: the canonical origin
  plus the connection security, protocol and transport configuration. Path, query and request
  headers never participate, and the function-valued `resolver` is deliberately excluded (two
  configurations differing only in resolver share an entry and use the resolver of the entry's
  opening owner).

  The standalone connection configuration lives in `Client.Standalone`; this module carries the
  shared connection configuration and the multi-worker `Config`.
-/
import Http.Client.Config
import Http.Client.Profile
import Http.Client.Signer
import Http.Policy.Redirect
import Http.Policy.Retry
import Http.Protocol
import Http.Wire.Types
import LeanIn.Net.Resolver
import TransportLeanin.Config

namespace TransportLeanin.Client

open Http

/-- Connection-level configuration for one destination: protocol preference, TLS security, wire
limits, TLS plaintext read geometry, connect budget and resolver. No `Repr`/`BEq`: `resolver` is
function-valued. -/
structure ConnectionConfig where
  /-- Strategy-level protocol preference. -/
  protocol : Http.Protocol.Preference := .negotiate
  /-- Connection-level TLS/mTLS/verification settings. -/
  tls : Http.Client.TlsConfig := {}
  /-- Wire head and trailer limits. -/
  limits : Http.Wire.Limits := {}
  /-- The most plaintext bytes one TLS read asks for. -/
  recvChunkSize : UInt64 := 65536
  /-- The total connect budget. -/
  connectTimeout : Std.Time.Millisecond.Offset := Std.Time.Millisecond.Offset.ofNat 10000
  /-- The host resolver. Function-valued, so excluded from `PoolKey`. -/
  resolver : LeanIn.Net.Resolver := LeanIn.Net.Resolver.default

/-- The compatibility key of one pooled destination entry: canonical origin plus the connection
security, protocol and transport configuration. The resolver is function-valued and excluded. -/
structure PoolKey where
  /-- Canonical destination origin. -/
  origin : Http.Client.Origin
  /-- Protocol preference. -/
  protocol : Http.Protocol.Preference
  /-- TLS/mTLS/verification settings. -/
  tls : Http.Client.TlsConfig
  /-- Wire limits. -/
  limits : Http.Wire.Limits
  /-- TLS read chunk size. -/
  recvChunkSize : UInt64
  /-- Connect budget in whole milliseconds. -/
  connectTimeoutMs : Nat
deriving Repr, BEq, DecidableEq

/-- The connection configuration's compatibility key for `origin`. Two configurations that differ
only in their resolver produce the same key. -/
def ConnectionConfig.poolKey (config : ConnectionConfig) (origin : Http.Client.Origin) : PoolKey :=
  let millis := config.connectTimeout.toInt
  { origin := origin
    protocol := config.protocol
    tls := config.tls
    limits := config.limits
    recvChunkSize := config.recvChunkSize
    connectTimeoutMs := if millis ≤ 0 then 0 else millis.toNat }

/-- Configuration shared by the multi-worker client and its per-worker pools. -/
structure Config where
  /-- Connection-level configuration. -/
  connection : ConnectionConfig := {}
  /-- Retry policy applied by the session. -/
  retry : Http.Policy.Retry.Policy Nat := {}
  /-- Redirect hop limits. -/
  redirectLimits : Http.Policy.Redirect.Limits := {}
  /-- Whole-response body bound in octets. -/
  maxBodyBytes : Nat := Http.Wire.defaultMaxBodyBytes
  /-- The most HTTP/1.1 connections one worker opens per destination (the h2 connection is
  always one). -/
  maxConnections : Nat := 1
  /-- The bounded pending queue length per worker and destination. -/
  pendingLimit : Nat := 64
  /-- The finite drain deadline in milliseconds. -/
  drainDeadlineMs : Nat := 5000
  /-- Optional defaults/profile view applied per attempt and hop. -/
  profile : Option Http.Client.Profile := none
  /-- Optional destination-, body- and replay-aware request signer. -/
  signer : Option Http.Client.RequestSigner := none
  /-- Injected timestamp source for the signer context. -/
  now : IO Nat := pure 0

end TransportLeanin.Client
