/-
  Connection-level configuration and compatibility key for the LeanIn client facade.

  `PoolKey` is the compatibility key an `OriginPool` entry is shared by: the canonical origin
  plus the connection security, protocol and transport configuration, including the TLS
  server-name override carried by `TlsConfig.serverName`. Path, query and request headers never
  participate, and the function-valued `resolver` is deliberately excluded (two configurations
  differing only in resolver share an entry and use the resolver of the entry's opening owner).
  `ConnectionConfig` and `PoolKey` carry the same `Http.Protocol.Preference` consistently;
  `.negotiate` is the single adaptive H2/H1 ALPN handshake that never offers `h3`, `.http3` is
  explicit-only and refused typed before any socket or pool entry, and this client is the TCP/TLS
  HTTP/1.1 and HTTP/2 route while `TransportQuic` is the separate UDP/QUIC explicit HTTP/3 route.
-/
import Http.Client.Config
import Http.H2.Connection
import Http.Wire.Types
import Http.Protocol
import LeanIn.Net.Resolver
import TransportLeanin.Config

namespace TransportLeanin.Client

open Http

/-- Connection-level configuration for one destination: protocol preference, TLS security, wire
limits, TLS plaintext read geometry, connect budget and resolver. No `Repr`/`BEq`: `resolver` is
function-valued. -/
structure ConnectionConfig where
  /-- Strategy-level protocol preference, carried unchanged into `PoolKey.protocol`. The default
  `.negotiate` is the adaptive H2/H1 ALPN handshake and never offers `h3`; `.http3` is
  explicit-only and refused typed before any socket or pool work. -/
  protocol : Http.Protocol.Preference := .negotiate
  /-- Connection-level TLS/mTLS/verification settings, including the optional TLS server-name
  override used for SNI and peer-certificate verification. -/
  tls : Http.Client.TlsConfig := {}
  /-- Wire head and trailer limits. -/
  limits : Http.Wire.Limits := {}
  /-- The most plaintext bytes one TLS read asks for. -/
  recvChunkSize : UInt64 := 65536
  /-- The total connect budget. -/
  connectTimeout : Std.Time.Millisecond.Offset := Std.Time.Millisecond.Offset.ofNat 10000
  /-- HTTP/2 receive-window scaling and credit batching. Accepted forms:
  `initialStreamWindowSize` in `1..2147483647`, `connectionReceiveWindow` in
  `65535..2147483647` (it cannot shrink below the protocol initial connection window), and
  `windowUpdateThreshold` in `0..2147483647`; an invalid value is refused typed
  `Error.invalidH2ReceiveWindow` before any socket work. Applies only when an HTTP/2 route or
  session is selected; HTTP/1.1 routes ignore it. The default keeps the 65,535-octet windows and
  immediate credit return. -/
  h2ReceiveWindow : Http.H2.ReceiveWindowSettings := {}
  /-- The host resolver. Function-valued, so excluded from `PoolKey`. -/
  resolver : LeanIn.Net.Resolver := LeanIn.Net.Resolver.default

/-- The compatibility key of one pooled destination entry: canonical origin plus the connection
security, protocol and transport configuration. The resolver is function-valued and excluded. -/
structure PoolKey where
  /-- Canonical destination origin. -/
  origin : Http.Client.Origin
  /-- Protocol preference, matching the connection configuration's `protocol`. -/
  protocol : Http.Protocol.Preference
  /-- TLS/mTLS/verification settings, including the TLS server-name override for SNI and
  peer-certificate verification. -/
  tls : Http.Client.TlsConfig
  /-- Wire limits. -/
  limits : Http.Wire.Limits
  /-- TLS read chunk size. -/
  recvChunkSize : UInt64
  /-- Connect budget in whole milliseconds. -/
  connectTimeoutMs : Nat
  /-- HTTP/2 receive-window configuration, matching the connection configuration's
  `h2ReceiveWindow`. -/
  h2ReceiveWindow : Http.H2.ReceiveWindowSettings := {}
deriving Repr, BEq, DecidableEq

/-- The connection configuration's compatibility key for `origin`. Two configurations that differ
only in their resolver produce the same key; configurations with different TLS server-name
overrides produce different keys. -/
def ConnectionConfig.poolKey (config : ConnectionConfig) (origin : Http.Client.Origin) : PoolKey :=
  let millis := config.connectTimeout.toInt
  { origin := origin
    protocol := config.protocol
    tls := config.tls
    limits := config.limits
    recvChunkSize := config.recvChunkSize
    connectTimeoutMs := if millis ≤ 0 then 0 else millis.toNat
    h2ReceiveWindow := config.h2ReceiveWindow }

namespace Internal

/-- The resolved per-worker endpoint configuration shared by `Standalone`, `Client` and
`OriginPool` entries: the canonical origin, connection-level settings and per-worker pool knobs. -/
structure EndpointConfig where
  origin : Http.Client.Origin
  connection : ConnectionConfig := {}
  maxConnections : Nat := 1
  pendingLimit : Nat := 64
  drainDeadlineMs : Nat := 5000
  maxBodyBytes : Nat := Http.Wire.defaultMaxBodyBytes

end Internal

end TransportLeanin.Client
